// Execute the actual page handlers with a minimal DOM; tests durability, not layout.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const LocalData = require('../local-data.js');
function page() {
  let raw = null, fail = false;
  const elements = new Map();
  function element(selector) {
    if (!elements.has(selector)) elements.set(selector, {
      value:'', dataset:{}, listeners:{}, textContent:'', innerHTML:'', children:Array.from({length:3},()=>({classList:{toggle(){}}})),
      classList:{toggle(){},add(){},remove(){}}, showModal(){this.open=true;}, close(){this.open=false;}, focus(){}, setAttribute(){}, scrollIntoView(){},
      addEventListener(name,fn){this.listeners[name]=fn;},querySelectorAll(){return[];},
    });
    return elements.get(selector);
  }
  const storage = {getItem:()=>raw,setItem:(key,v)=>{if(fail)throw Error('quota');if(!key.startsWith('__'))raw=v;},removeItem(){}};
  const context = vm.createContext({LocalData, console, Blob, AbortSignal, Date, Math, Set, JSON,
    navigator:{locks:{request:async(_,save)=>save()}},
    localStorage:storage, setTimeout:()=>0, clearTimeout(){},setInterval(){},
    fetch:async()=>{throw Error('offline');},
    window:{crypto:require('node:crypto').webcrypto,addEventListener(){}},
    document:{querySelector:element,querySelectorAll:()=>[],body:{style:{}},addEventListener(){}}
  });
  const inline=fs.readFileSync(require('node:path').join(__dirname,'../index.html'),'utf8').split('<script>')[1].split('</script>')[0];
  vm.runInContext(inline,context);
  return {element, context, read:()=>JSON.parse(raw), fail:()=>{fail=true;}, run:s=>vm.runInContext(s,context)};
}
test('actual project form commits parent and ALL initial blocks in a single storage write',async()=>{
  const p=page();p.run(`state.activeBag='project'; state.pendingBlocks=[{id:'b1',text:'one',ordered:true},{id:'b2',text:'two',ordered:false}]; bindForm('project');`);
  p.element('#title').value='Project';p.element('#kind').value='项目';p.element('#status').value='推进中';
  await p.element('#itemForm').listeners.submit({preventDefault(){}});
  assert.equal(p.read().items.project.length,1);
  assert.equal(p.read().outbox.length,3);
  assert.deepEqual(p.read().outbox.map(x=>x.sequence_id),[1,2,3]);
  assert.deepEqual(p.read().outbox.map(x=>x.operation_type),['upsert','upsert_block','upsert_block']);
});
test('actual project form retains input and draft blocks when storage is full',async()=>{
  const p=page();p.run(`state.pendingBlocks=[{id:'b',text:'one',ordered:true}];bindForm('project');`);
  p.element('#title').value='unsaved';p.fail();
  await p.element('#itemForm').listeners.submit({preventDefault(){}});
  assert.equal(p.element('#title').value,'unsaved');
  assert.equal(p.run('state.items.project.length'),0);
  assert.equal(p.run('state.outbox.length'),0);
  assert.equal(p.run('state.pendingBlocks.length'),1);
  assert.match(p.element('#saveState').textContent,/未保存/);
});
test('actual append form saves notes and operation together offline',async()=>{
  const p=page();p.run(`state.items.next=[{id:'n',title:'x',note:'before'}];bindForm('next');`);
  p.element('#appendTarget').value='n';p.element('#appendText').value='after';
  await p.element('#appendForm').listeners.submit({preventDefault(){}});
  assert.equal(p.read().items.next[0].note,'before\nafter');
  assert.equal(p.read().outbox[0].payload.note,'before\nafter');
});
test('actual page keeps local edits while cached remote snapshot arrives',async()=>{
  const p=page();p.run(`state.items.next=[{id:'n',title:'local'}];state.outbox=[{operation_id:'new',local_id:'n'}];`);
  await p.run(`applySyncResponse({ok:true,status:{connection_status:'connected'},remote_snapshot:{items:{next:[{id:'n',title:'remote'}],project:[],wish:[],maybe:[]},covered_operation_ids:[]}})`);
  assert.equal(p.read().items.next[0].title,'local');
  assert.equal(p.read().outbox.length,1);
});
test('remote merge queued behind a user save rechecks dirty data AFTER obtaining the lock',async()=>{
  const p=page();
  p.run(`let lockQueue=Promise.resolve();navigator.locks.request=(_,save)=>{const job=lockQueue.then(save);lockQueue=job.catch(()=>{});return job;};`);
  const local=p.run(`commitLocal((d,e)=>{d.items.next.push({id:'n',title:'new local'});e({operation_type:'upsert',local_id:'n',payload:{title:'new local'}});})`);
  const remote=p.run(`applySyncResponse({ok:true,status:{connection_status:'connected'},remote_snapshot:{items:{next:[{id:'remote-other',title:'remote'}],project:[],wish:[],maybe:[]},covered_operation_ids:[]}})`);
  await Promise.all([local,remote]);
  assert.equal(p.read().items.next.find(i=>i.id==='n').title,'new local');
  assert.equal(p.read().outbox.length,1);
  assert.equal(p.read().items.next.length,2);
});

test('actual editor moves a project without dropping blocks and refuses unconfirmed movement',async()=>{
  const p=page();p.run(`state.items.project=[{id:'p',title:'Project',status:'推进中',note:'keep',blocks:[{id:'b',text:'block'}]}];openEditor('p',true);`);
  p.element('#editBag').value='wish';p.element('#editBag').listeners.change();
  await p.element('#editForm').listeners.submit({preventDefault(){}});
  assert.match(p.element('#editorError').textContent,/确认/);assert.equal(p.read(),null);
  p.element('#preserveBlocks').checked=true;
  await p.element('#editForm').listeners.submit({preventDefault(){}});
  assert.equal(p.read().items.project.length,0);assert.equal(p.read().items.wish[0].id,'p');
  assert.equal(p.read().items.wish[0].blocks[0].id,'b');assert.equal(p.element('#editDialog').open,false);
});
test('actual editor rejects stale item instead of overwriting concurrent changes',async()=>{
  const p=page();p.run(`state.items.next=[{id:'n',title:'before',status:'待做'}];openEditor('n');state.items.next[0].title='changed elsewhere';`);
  p.element('#editTitle').value='my edit';p.element('#editStatus').value='待做';
  await p.element('#editForm').listeners.submit({preventDefault(){}});
  assert.match(p.element('#editorError').textContent,/已被更新/);
  assert.equal(p.run('state.items.next[0].title'),'changed elsewhere');assert.equal(p.element('#editDialog').open,true);
});
test('actual import requires preview and only confirmation writes selected non-duplicates',async()=>{
  const p=page();p.element('#importBtn').listeners.click();
  p.element('#importInput').value='one\ntwo\none';p.element('#importDefaultBag').value='maybe';
  p.element('#previewImport').listeners.click();
  assert.equal(p.read(),null);assert.match(p.element('#importSummary').textContent,/疑似重复 1/);
  await p.element('#confirmImport').listeners.click();
  assert.equal(p.read().items.maybe.length,2);assert.equal(p.read().outbox.length,2);
});
test('actual archive and restore actions retain the previous state and payload',async()=>{
  const p=page();p.run(`state.items.next=[{id:'n',title:'test',status:'推进中',note:'keep'}];`);
  await p.run(`runItemAction('archive','n')`);assert.equal(p.read().archivedItems.length,1);
  await p.run(`runItemAction('restore','n')`);assert.equal(p.read().items.next[0].status,'推进中');
  assert.equal(p.read().items.next[0].note,'keep');assert.deepEqual(p.read().outbox.map(op=>op.operation_type),['archive','upsert']);
});

test('editor storage failure leaves item in its original bag and keeps the dialog open',async()=>{
  const p=page();p.run(`state.items.project=[{id:'p',title:'Project',status:'暂停',blocks:[{id:'b',text:'keep'}]}];openEditor('p',true);`);
  p.element('#editBag').value='wish';p.element('#preserveBlocks').checked=true;p.fail();
  await p.element('#editForm').listeners.submit({preventDefault(){}});
  assert.equal(p.run('state.items.project.length'),1);assert.equal(p.run('state.items.wish.length'),0);
  assert.equal(p.run('state.outbox.length'),0);assert.equal(p.element('#editDialog').open,true);
});
test('changing import input or selecting an oversized file invalidates the old preview',async()=>{
  const p=page();p.element('#importBtn').listeners.click();p.element('#importInput').value='one';p.element('#previewImport').listeners.click();
  assert.equal(p.element('#confirmImport').disabled,false);
  await p.element('#importFile').listeners.change({target:{files:[{size:6000000}],value:'large.json'}});
  assert.equal(p.element('#confirmImport').disabled,true);
  await p.element('#confirmImport').listeners.click();assert.equal(p.read(),null);
});
test('Enter in the new-project block field adds just a block, never submits the parent',()=>{
  const p=page();p.run(`bindForm('project');`);
  p.element('#title').value='keep editing';p.element('#blockText').value='child one';p.element('#blockOrder').value='ordered';
  let prevented=false;
  p.element('#blockText').listeners.keydown({key:'Enter',isComposing:false,preventDefault(){prevented=true;}});
  assert.equal(prevented,true);assert.equal(p.run('state.pendingBlocks.length'),1);
  assert.equal(p.run('state.items.project.length'),0);assert.equal(p.read(),null);
  assert.equal(p.element('#title').value,'keep editing');assert.equal(p.element('#blockText').value,'');
});
test('editor Enter stages additional blocks and Save appends them atomically to the existing plan',async()=>{
  const p=page();p.run(`state.items.project=[{id:'p',title:'existing',status:'推进中',blocks:[{id:'old',text:'old',ordered:false}]}];openEditor('p');`);
  p.element('#editNewBlock').value='new block';p.element('#editBlockOrder').value='ordered';
  let prevented=false;
  p.element('#editNewBlock').listeners.keydown({key:'Enter',isComposing:false,preventDefault(){prevented=true;}});
  assert.equal(prevented,true);assert.equal(p.read(),null);
  p.element('#editStatus').value='推进中';
  await p.element('#editForm').listeners.submit({preventDefault(){}});
  assert.equal(p.read().items.project.length,1);
  assert.equal(p.read().items.project[0].blocks.length,2);
  const op=p.read().outbox.find(op=>op.operation_type==='upsert_block');
  assert.equal(op.payload.parent_local_id,'p');assert.equal(op.payload.content,'new block');assert.equal(op.payload.sort,1);
});
test('IME Enter does not add a half-composed block; empty Enter never submits the parent',()=>{
  const p=page();p.run(`bindForm('project');`);p.element('#blockText').value='输入中';
  p.element('#blockText').listeners.keydown({key:'Enter',isComposing:true,preventDefault(){throw Error('must not interrupt IME');}});
  assert.equal(p.run('state.pendingBlocks.length'),0);
  p.element('#blockText').value='';let prevented=false;
  p.element('#blockText').listeners.keydown({key:'Enter',isComposing:false,preventDefault(){prevented=true;}});
  assert.equal(prevented,true);assert.equal(p.read(),null);
});
test('explicit save includes the final block text even if Add was not clicked',async()=>{
  const p=page();p.run(`bindForm('project');`);p.element('#title').value='p';p.element('#status').value='推进中';p.element('#kind').value='项目';p.element('#blockText').value='last unadded block';
  await p.element('#itemForm').listeners.submit({preventDefault(){}});
  assert.equal(p.read().items.project[0].blocks[0].text,'last unadded block');
  assert.equal(p.read().outbox.filter(op=>op.operation_type==='upsert_block').length,1);
});
test('cached snapshot cannot satisfy a new refresh request or claim cloud is synchronized',async()=>{
  const p=page();await new Promise(resolve=>setImmediate(resolve));
  const stale={items:{next:[],project:[],wish:[],maybe:[]},covered_operation_ids:[],pull_generation:0,pulled_at:new Date().toISOString()};
  p.context.fetch=async()=>({ok:true,json:async()=>({ok:true,status:{connection_status:'connected'},requested_pull_generation:1,remote_snapshot:stale})});
  await p.run(`requestCloudRefresh()`);
  assert.match(p.element('#saveState').textContent,/刷新/);
  p.context.freshSnapshot={...stale,pull_generation:1};
  await p.run(`applySyncResponse({ok:true,status:{connection_status:'connected'},remote_snapshot:freshSnapshot})`);
  assert.equal(p.element('#saveState').textContent,'已与飞书同步');
  assert.equal(p.read().outbox.length,0);
});

test('late cached response never rolls back a newer Feishu snapshot',async()=>{
  const p=page();await new Promise(resolve=>setImmediate(resolve));
  p.context.newSnapshot={items:{next:[{id:'r',title:'new cloud'}],project:[],wish:[],maybe:[]},covered_operation_ids:[],pulled_at:'2026-12-18T12:00:02Z'};
  p.context.oldSnapshot={items:{next:[{id:'r',title:'old cloud'}],project:[],wish:[],maybe:[]},covered_operation_ids:[],pulled_at:'2026-12-18T12:00:01Z'};
  await p.run(`applySyncResponse({ok:true,status:{connection_status:'connected'},remote_snapshot:newSnapshot})`);
  await p.run(`applySyncResponse({ok:true,status:{connection_status:'connected'},remote_snapshot:oldSnapshot})`);
  assert.equal(p.read().items.next[0].title,'new cloud');
});
