/* One durable snapshot: business data + ordered outbox. No network here. */
(function (root) {
  'use strict';
  const BAGS = ['next', 'project', 'wish', 'maybe'];
  const clone = (value) => JSON.parse(JSON.stringify(value));
  function validate(data) {
    if (!data || !data.items || !BAGS.every(key => Array.isArray(data.items[key])) || !Array.isArray(data.outbox)) {
      throw new Error('本地备份格式无效，请先导出并检查，未覆盖原数据。');
    }
    if (data.archivedItems != null && !Array.isArray(data.archivedItems)) throw new Error('归档数据格式无效。');
    if (data.version && ![1, 2].includes(data.version)) throw new Error('本地数据版本较新，请更新页面。');
    return data;
  }
  function commit(current, mutate, storage, key) {
    validate(current);
    const stored = storage.getItem(key);
    if (stored && (JSON.parse(stored).revision || 0) !== (current.revision || 0)) {
      throw new Error('另一个页面更新了数据，请刷新后重试；当前输入尚未保存。');
    }
    const draft = clone(current);
    draft.version = 2;
    draft.nextSequence = draft.nextSequence || draft.outbox.reduce((max, op) => Math.max(max, op.sequence_id || 0), 0) + 1;
    const enqueue = (op) => {
      const sequence = draft.nextSequence++;
      draft.outbox.push({
        ...clone(op), sequence_id: sequence,
        operation_id: op.operation_id || `op-${draft.installId}-${sequence}`,
        created_at: new Date().toISOString(), retry_count: 0, status: 'pending', last_error: '',
      });
    };
    mutate(draft, enqueue);
    draft.revision = (current.revision || 0) + 1;
    draft.updatedAt = new Date().toISOString();
    validate(draft);
    // setItem replaces a single key atomically. Publish memory only after success.
    storage.setItem(key, JSON.stringify(draft));
    return draft;
  }
  function merge(current, snapshot) {
    const next = clone(current);
    if (!snapshot) return next;
    validate({ items: snapshot.items, outbox: [] });
    const conflicted = snapshot.conflicted_operations || [];
    const conflictIds = new Set(conflicted.map(op=>op.operation_id));
    const knownConflicts = new Map((current.syncConflicts||[]).map(op=>[op.operation_id,op]));
    for (const op of conflicted) knownConflicts.set(op.operation_id,clone(op));
    next.syncConflicts=[...knownConflicts.values()];
    const covered = new Set([...(snapshot.covered_operation_ids || []),...conflictIds]);
    next.outbox = next.outbox.filter(op => !covered.has(op.operation_id));
    const dirty = new Set();
    for (const op of next.outbox) {
      dirty.add(op.local_id);
      if (op.payload?.parent_local_id) dirty.add(op.payload.parent_local_id);
    }
    const local = new Map([...BAGS.flatMap(bag=>current.items[bag]),...(current.archivedItems||[])].map(item=>[item.id,item]));
    const preserveLocal = remote => {
      const item=clone(remote), saved=local.get(item.id);
      for (const key of ['history','archivedFromStatus','completionPreviousStatus']) {
        if (saved && Object.hasOwn(saved,key)) item[key]=clone(saved[key]);
      }
      return item;
    };
    // Do not resurrect locally archived objects or erase unsynced local edits.
    for (const bag of BAGS) {
      next.items[bag] = snapshot.items[bag].filter(item => !dirty.has(item.id)).map(preserveLocal);
      next.items[bag].push(...current.items[bag].filter(item => dirty.has(item.id)));
    }
    next.archivedItems = (snapshot.archivedItems || current.archivedItems || []).filter(item=>!dirty.has(item.id)).map(preserveLocal);
    next.archivedItems.push(...(current.archivedItems||[]).filter(item=>dirty.has(item.id)));
    next.seeded = true;
    next.lastPullAt = snapshot.pulled_at;
    return next;
  }
  const STATUS = { next: ['待做', '推进中', '已完成'], project: ['待启动', '推进中', '等日期', '暂停', '已完成'], wish: [], maybe: [] };
  const defaultStatus = bag => bag === 'next' ? '待做' : bag === 'project' ? '待启动' : '';
  const validStatus = (bag, status) => STATUS[bag]?.includes(status) || (['wish','maybe'].includes(bag) && ['', '已完成'].includes(status));
  function locate(data, id) {
    for (const bag of BAGS) {
      const item = data.items[bag].find(item => item.id === id);
      if (item) return { bag, item, archived: false };
    }
    const item = (data.archivedItems || []).find(item => item.id === id);
    if (item) return { bag: item.bag, item, archived: true };
    throw new Error('条目已变化，请刷新后重试。');
  }
  function remember(item, action, detail = {}) {
    item.updatedAt = new Date().toISOString();
    item.history = [...(item.history || []), { at: item.updatedAt, action, ...clone(detail) }];
  }
  function queueItem(enqueue, item, bag) {
    enqueue({ operation_type: 'upsert', table: 'todo_事项', local_id: item.id, payload: { ...clone(item), bag } });
  }
  function queueBlock(enqueue, item, block) {
    const index = (item.blocks || []).filter(b => b.ordered).findIndex(b => b.id === block.id);
    enqueue({operation_type:'upsert_block', table:'todo_小块', local_id:block.id, payload:{
      remoteVersion:block.remoteVersion, parentRemoteVersion:item.remoteVersion,
      parent_local_id:item.id, content:block.text, ordered:!!block.ordered,
      sort:block.ordered ? index+1 : 0, done:!!block.done
    }});
  }
  function updateItem(data, enqueue, id, patch) {
    const {item, bag, archived} = locate(data,id);
    if (archived) throw new Error('请先恢复归档条目再编辑。');
    const allowed = ['title','note','why','nextAction','kind','importance','status'];
    const changes = {};
    for (const key of allowed) if (Object.hasOwn(patch,key) && patch[key] !== item[key]) {
      if (typeof patch[key] !== 'string') throw new Error('字段内容需要是文本。');
      if (key === 'title' && !patch[key].trim()) throw new Error('标题不能为空。');
      if (key === 'status' && !validStatus(bag,patch[key])) throw new Error('当前袋子不支持这个状态。');
      changes[key] = {before:item[key] ?? '', after:patch[key]};
    }
    if (!Object.keys(changes).length) return;
    if (changes.status?.after === '已完成') item.completionPreviousStatus = item.status || defaultStatus(bag);
    for (const [key,change] of Object.entries(changes)) item[key] = change.after;
    remember(item,'编辑', {changes}); queueItem(enqueue,item,bag);
  }
  function moveItem(data, enqueue, id, target, {preserveBlocks = false} = {}) {
    const {item,bag,archived} = locate(data,id);
    if (!BAGS.includes(target) || archived) throw new Error('移动目标无效，请先恢复归档条目。');
    if (bag === target) return;
    if (item.blocks?.length && !preserveBlocks) throw new Error('请先确认随条目保留全部小块。');
    data.items[bag] = data.items[bag].filter(entry=>entry.id!==id);
    const previousStatus=item.status || '';
    item.status = validStatus(target,item.status) ? item.status : defaultStatus(target);
    if (target === 'project' && !item.kind) item.kind = '项目';
    if (target === 'next' && !item.importance) item.importance = '中';
    delete item.completionPreviousStatus;
    remember(item,'移动',{from:bag,to:target,previousStatus,status:item.status}); data.items[target].push(item); queueItem(enqueue,item,target);
  }
  function completeItem(data, enqueue, id) {
    const {item,bag} = locate(data,id);
    const status = item.status === '已完成'
      ? (validStatus(bag,item.completionPreviousStatus) ? item.completionPreviousStatus : defaultStatus(bag)) : '已完成';
    updateItem(data,enqueue,id,{status});
  }
  function archiveItem(data, enqueue, id) {
    const {item,bag,archived} = locate(data,id);
    if (archived) return;
    item.archivedFromStatus = item.status || defaultStatus(bag);
    item.bag = bag; item.status = '已归档'; remember(item,'归档');
    data.items[bag] = data.items[bag].filter(entry=>entry.id!==id);
    (data.archivedItems ||= []).push(item);
    enqueue({operation_type:'archive',table:'todo_事项',local_id:id,payload:{status:'已归档',remoteVersion:item.remoteVersion}});
  }
  function restoreItem(data, enqueue, id) {
    const {item,bag,archived} = locate(data,id);
    if (!archived) return;
    item.status = validStatus(bag,item.archivedFromStatus) ? item.archivedFromStatus : defaultStatus(bag);
    remember(item,'恢复'); data.archivedItems = data.archivedItems.filter(entry=>entry.id!==id);
    data.items[bag].push(item); queueItem(enqueue,item,bag);
  }
  function addBlock(data, enqueue, id, block) {
    const {item,archived}=locate(data,id);
    if (archived) throw new Error('归档条目请先恢复。');
    if (!block.id || typeof block.text!=='string' || !block.text.trim()) throw new Error('小块内容不能为空。');
    if ((item.blocks||[]).some(existing=>existing.id===block.id)) throw new Error('小块 ID 已存在。');
    const added={id:block.id,text:block.text.trim(),ordered:!!block.ordered,done:!!block.done};
    (item.blocks ||= []).push(added); remember(item,'新增小块',{blockId:added.id}); queueBlock(enqueue,item,added);
  }
  function updateBlock(data, enqueue, id, blockId, patch) {
    const {item,archived} = locate(data,id);
    if (archived) throw new Error('归档条目请先恢复。');
    const block = (item.blocks || []).find(block=>block.id===blockId);
    if (!block) throw new Error('小块已变化，请重新打开。');
    const changes = {};
    if (Object.hasOwn(patch,'text')) {
      if (typeof patch.text !== 'string' || !patch.text.trim()) throw new Error('小块内容不能为空。');
      if (block.text !== patch.text) changes.text = {before:block.text,after:patch.text};
    }
    if (Object.hasOwn(patch,'done') && !!block.done !== !!patch.done) changes.done = {before:!!block.done,after:!!patch.done};
    if (!Object.keys(changes).length) return;
    for (const [key,value] of Object.entries(changes)) block[key] = value.after;
    remember(item,'修改小块',{blockId,changes}); queueBlock(enqueue,item,block);
  }
  const normalizeTitle = title => title.normalize('NFKC').toLocaleLowerCase().replace(/[\p{P}\p{Z}\s]/gu,'');
  function prepareImport(input, data, defaultBag = 'next') {
    if (!BAGS.includes(defaultBag)) throw new Error('请选择默认袋子。');
    let source;
    if (typeof input === 'string') {
      if (input.length > 5*1024*1024) throw new Error('每次请导入不超过 5 MB 的内容。');
      const text = input.trim();
      if (!text) throw new Error('请先粘贴内容或选择文件。');
      source = /^[\[{]/.test(text) ? JSON.parse(text) : text.split(/\r?\n/).filter(line=>line.trim()).map(title=>({title:title.replace(/^\s*[-*•]\s+/,'').trim(),bag:defaultBag}));
    } else source = input;
    let entries;
    if (Array.isArray(source)) entries = source;
    else if (source?.items && typeof source.items === 'object' && !Array.isArray(source.items)) {
      validate({...source,outbox:source.outbox || []});
      entries = BAGS.flatMap(bag=>source.items[bag].map(item=>({...item,bag})));
      entries.push(...(source.archivedItems || []).map(item=>({...item,archived:true})));
    } else throw new Error('支持每行一条文本、JSON 数组或本网站导出的 JSON。');
    if (!entries.length || entries.length > 2000) throw new Error('每次请导入 1 至 2000 条。');
    const all = [...BAGS.flatMap(bag=>data.items[bag].map(item=>({...item,bag}))),...(data.archivedItems||[])];
    const seenIds = new Set(all.map(item=>item.id));
    const seenTitles = new Set(all.map(item=>normalizeTitle(item.title)));
    const labelBags = {'下一步':'next','项目 / 计划':'project','项目·计划':'project','愿望':'wish','Maybe':'maybe'};
    return entries.map((entry,index)=>{
      if (!entry || typeof entry !== 'object' || typeof entry.title !== 'string' || !entry.title.trim()) throw new Error(`第 ${index+1} 条缺少标题。`);
      const bag = labelBags[entry.bag] || entry.bag || defaultBag;
      if (!BAGS.includes(bag)) throw new Error(`第 ${index+1} 条袋子无效。`);
      for (const field of ['note','why','nextAction','kind','importance','status','parentLocalId','parent_local_id']) {
        if (entry[field] != null && typeof entry[field] !== 'string') throw new Error(`第 ${index+1} 条的 ${field} 需要是文本。`);
      }
      if (entry.history != null && !Array.isArray(entry.history)) throw new Error(`第 ${index+1} 条的历史格式无效。`);
      const archived = entry.archived === true || entry.status === '已归档';
      const item = clone(entry); item.title = item.title.trim();
      if (item.id != null && typeof item.id !== 'string') throw new Error(`第 ${index+1} 条 ID 无效。`);
      if (item.blocks != null && !Array.isArray(item.blocks)) throw new Error(`第 ${index+1} 条小块格式无效。`);
      item.blocks = (item.blocks || []).map(block=>{
        if (!block || typeof block.text !== 'string' || !block.text.trim()) throw new Error(`第 ${index+1} 条的小块缺少内容。`);
        for (const key of ['ordered','done']) if (block[key] != null && typeof block[key] !== 'boolean') throw new Error(`第 ${index+1} 条小块的 ${key} 需要是布尔值。`);
        return {...block,text:block.text.trim(),ordered:!!block.ordered,done:!!block.done};
      });
      const sameId = !!item.id && seenIds.has(item.id);
      const duplicate = sameId || seenTitles.has(normalizeTitle(item.title));
      if (item.id) seenIds.add(item.id); seenTitles.add(normalizeTitle(item.title));
      const status = archived ? '已归档' : (validStatus(bag,item.status) ? item.status : defaultStatus(bag));
      return {key:index, item:{...item,bag,status}, bag, archived, duplicate, sameId,
        reason:sameId?'ID 已存在':duplicate?'标题相同或相近（含本批次）':'新条目', selected:!duplicate};
    });
  }
  function importRows(data, enqueue, rows, makeId) {
    const selected = rows.filter(row=>row.selected);
    if (!selected.length) throw new Error('请至少选择一条。');
    const original = [...BAGS.flatMap(bag=>data.items[bag]),...(data.archivedItems||[])];
    const existingTitles = new Set(original.map(item=>normalizeTitle(item.title)));
    const usedIds = new Set(original.map(item=>item.id));
    const usedBlocks = new Set(original.flatMap(item=>item.blocks||[]).map(block=>block.id));
    const mapping = new Map(original.map(item=>[item.id,item.id]));
    const imported = [];
    for (const row of selected) {
      const item = clone(row.item), bag=row.bag;
      // Imports are explicit new submissions, not replays of another cache's baseline.
      delete item.remoteVersion;
      if (!BAGS.includes(bag)) throw new Error('导入袋子无效。');
      if (!row.duplicate && existingTitles.has(normalizeTitle(item.title))) throw new Error('本地内容已变化，出现新的重复标题；请重新预览。');
      if (item.id && usedIds.has(item.id)) throw new Error('部分 ID 已存在；请重新预览，重复 ID 不会覆盖。');
      const id=item.id || makeId();
      if (usedIds.has(id)) throw new Error('导入 ID 重复。');
      if (item.id) mapping.set(item.id,id);
      usedIds.add(id); item.id=id; item.bag=bag;
      item.status = row.archived ? '已归档' : (validStatus(bag,item.status) ? item.status : defaultStatus(bag));
      item.blocks = (item.blocks||[]).map(block=>{
        const blockId = block.id || makeId();
        if (typeof blockId !== 'string' || usedBlocks.has(blockId)) throw new Error('小块 ID 已存在或重复，请检查后重新预览。');
        usedBlocks.add(blockId);
        const importedBlock={...block,id:blockId}; delete importedBlock.remoteVersion;
        return importedBlock;
      });
      remember(item,'导入'); imported.push({item,bag,archived:row.archived});
    }
    // Create all parents before any parent relation or block operation.
    for (const {item,bag,archived} of imported) {
      if (archived) (data.archivedItems ||= []).push(item); else data.items[bag].push(item);
      const payload = {...item}; delete payload.parentLocalId; delete payload.parent_local_id;
      queueItem(enqueue,payload,bag);
    }
    for (const {item,bag} of imported) {
      const parent=item.parentLocalId || item.parent_local_id;
      if (parent) {
        if (!mapping.has(parent)) throw new Error('关联父事项未导入或不存在，请一同导入。');
        item.parentLocalId=mapping.get(parent); queueItem(enqueue,item,bag);
      }
      for (const block of item.blocks) queueBlock(enqueue,item,block);
    }
    return imported.length;
  }
  const api = { commit, merge, validate, STATUS, defaultStatus, validStatus, locate, updateItem, moveItem, completeItem, archiveItem, restoreItem, addBlock, updateBlock, prepareImport, importRows };
  if (typeof module !== 'undefined') module.exports = api;
  root.LocalData = api;
})(typeof globalThis !== 'undefined' ? globalThis : this);
