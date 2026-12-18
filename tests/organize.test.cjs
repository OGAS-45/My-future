const test=require('node:test');
const assert=require('node:assert/strict');
const D=require('../local-data.js');
const empty=()=>({items:{next:[],project:[],wish:[],maybe:[]},archivedItems:[],outbox:[],installId:'organize',revision:0});
function memory(){let raw=null;return{getItem:()=>raw,setItem:(_,value)=>{raw=value;}};}
function project(){const d=empty();d.items.project=[{id:'p',title:'项目',status:'暂停',note:'保留备注',why:'原因',blocks:[{id:'b',text:'小块',ordered:true,done:false}],history:[{at:'2026-01-01',action:'新建'}]}];return d;}
function commit(data,fn,storage=memory()){return D.commit(data,fn,storage,'k');}
test('moving requires explicit preservation, keeps identity/fields/blocks and records history',()=>{
  const data=project(), storage=memory();
  assert.throws(()=>commit(data,(d,e)=>D.moveItem(d,e,'p','wish'),storage),/确认/);
  assert.equal(storage.getItem('k'),null);
  const next=commit(data,(d,e)=>D.moveItem(d,e,'p','wish',{preserveBlocks:true}),storage);
  assert.equal(next.items.project.length,0);const moved=next.items.wish[0];
  assert.equal(moved.id,'p');assert.equal(moved.status,'');assert.equal(moved.note,'保留备注');
  assert.equal(moved.blocks[0].id,'b');assert.equal(moved.history[0].action,'新建');
  assert.equal(moved.history[1].action,'移动');assert.equal(next.outbox[0].payload.bag,'wish');
});
test('editing is a patch; blank notes clear while blocks/ID remain',()=>{
  const next=commit(project(),(d,e)=>D.updateItem(d,e,'p',{title:'改名',note:'',id:'evil'}));
  const item=next.items.project[0];assert.equal(item.id,'p');assert.equal(item.note,'');assert.equal(item.blocks.length,1);
  assert.equal(item.history.at(-1).changes.title.before,'项目');assert.equal(next.outbox[0].payload.title,'改名');
});
test('status follows bag; wishes have no progress workflow',()=>{
  assert.throws(()=>commit(project(),(d,e)=>D.updateItem(d,e,'p',{status:'待做'})),/状态/);
  const data=empty();data.items.wish=[{id:'w',title:'愿望',status:''}];
  assert.throws(()=>commit(data,(d,e)=>D.updateItem(d,e,'w',{status:'推进中'})),/状态/);
  assert.equal(commit(data,(d,e)=>D.completeItem(d,e,'w')).items.wish[0].status,'已完成');
});
test('complete and reopen return to the previous status',()=>{
  const storage=memory();let data=commit(project(),(d,e)=>D.completeItem(d,e,'p'),storage);
  assert.equal(data.items.project[0].status,'已完成');
  data=commit(data,(d,e)=>D.completeItem(d,e,'p'),storage);
  assert.equal(data.items.project[0].status,'暂停');
});
test('archive survives reload and restore retains blocks, previous status and ID',()=>{
  const storage=memory();commit(project(),(d,e)=>D.archiveItem(d,e,'p'),storage);
  let data=JSON.parse(storage.getItem('k'));assert.equal(data.items.project.length,0);assert.equal(data.archivedItems[0].blocks.length,1);
  data=commit(data,(d,e)=>D.restoreItem(d,e,'p'),storage);
  assert.equal(data.archivedItems.length,0);assert.equal(data.items.project[0].status,'暂停');
  assert.equal(data.items.project[0].id,'p');assert.deepEqual(data.outbox.map(o=>o.operation_type),['archive','upsert']);
});
test('block edits and done state are independent of parent completion and survive move',()=>{
  const data=commit(project(),(d,e)=>{
    D.moveItem(d,e,'p','maybe',{preserveBlocks:true});
    D.updateBlock(d,e,'p','b',{text:'改过的小块',done:true});
  });
  assert.equal(data.items.maybe[0].blocks[0].done,true);assert.equal(data.items.maybe[0].status,'');
  assert.equal(data.outbox.at(-1).payload.parent_local_id,'p');assert.equal(data.outbox.at(-1).payload.sort,1);
});
test('preview plain text and title normalization detect duplicates without mutating state',()=>{
  const data=empty();data.items.next=[{id:'old',title:'Ａ，B'}];const before=JSON.stringify(data);
  const rows=D.prepareImport('a b\n一件事\n一件事',data,'wish');
  assert.deepEqual(rows.map(r=>r.selected),[false,true,false]);assert.equal(rows[1].bag,'wish');
  assert.equal(JSON.stringify(data),before);
});
test('preview backup detects same IDs and does not replay old operations',()=>{
  const source=empty();source.items.next=[{id:'n',title:'来自备份',note:'备注',remoteVersion:'old exported baseline'}];source.outbox=[{operation_id:'old-secret-operation',operation_type:'archive'}];
  const rows=D.prepareImport(JSON.stringify(source),empty());
  const next=commit(empty(),(d,e)=>D.importRows(d,e,rows,()=> 'generated'));
  assert.equal(next.outbox.length,1);assert.equal(next.outbox[0].operation_type,'upsert');
  assert.notEqual(next.outbox[0].operation_id,'old-secret-operation');assert.equal(next.outbox[0].payload.remoteVersion,undefined);assert.equal(next.items.next[0].note,'备注');
  assert.equal(D.prepareImport(JSON.stringify(source),next)[0].sameId,true);
});
test('import creates all items before linking parents and children; preserves explicit done state',()=>{
  const rows=D.prepareImport([{id:'child',title:'下一步',bag:'next',parentLocalId:'parent'},
    {id:'parent',title:'计划',bag:'project',blocks:[{id:'block',text:'内容',ordered:true,done:true}]}],empty());
  const next=commit(empty(),(d,e)=>D.importRows(d,e,rows,()=> 'generated'));
  assert.deepEqual(next.outbox.map(o=>o.local_id),['child','parent','child','block']);
  assert.equal(next.outbox[0].payload.parentLocalId,undefined);assert.equal(next.outbox[2].payload.parentLocalId,'parent');
  assert.equal(next.outbox[3].payload.done,true);
});
test('missing parent / repeated block IDs abort entire import atomically',()=>{
  const rows=D.prepareImport([{id:'n',title:'x',parentLocalId:'missing'}],empty());const storage=memory();
  assert.throws(()=>commit(empty(),(d,e)=>D.importRows(d,e,rows,()=> 'generated'),storage),/父事项/);
  assert.equal(storage.getItem('k'),null);
  const bad=D.prepareImport([{title:'a',blocks:[{id:'same',text:'1'}]},{title:'b',blocks:[{id:'same',text:'2'}]}],empty());
  let serial=0;assert.throws(()=>commit(empty(),(d,e)=>D.importRows(d,e,bad,()=>`n${++serial}`)),/小块 ID/);
});
test('import preview invalid field types are rejected before writes',()=>{
  assert.throws(()=>D.prepareImport([{title:'x',note:{unexpected:'value'}}],empty()),/需要是文本/);
  assert.throws(()=>D.prepareImport([{title:'x',blocks:[{}]}],empty()),/小块/);
  assert.throws(()=>D.prepareImport([{title:'x',blocks:[{text:'b',done:'false'}]}],empty()),/布尔值/);
});
test('clean remote merge keeps local history and restored archive content',()=>{
  const current=project();current.archivedItems=[{id:'a',bag:'next',title:'归档',history:[{action:'归档'}],archivedFromStatus:'推进中'}];
  const remote=empty().items;remote.project=[{id:'p',title:'远程修改',blocks:[]}];
  const next=D.merge(current,{items:remote,archivedItems:[{id:'a',bag:'next',title:'归档',status:'已归档',blocks:[{id:'b'}]}],covered_operation_ids:[]});
  assert.equal(next.items.project[0].title,'远程修改');assert.equal(next.items.project[0].history[0].action,'新建');
  assert.equal(next.archivedItems[0].archivedFromStatus,'推进中');assert.equal(next.archivedItems[0].blocks.length,1);
});
test('pending restore beats old archived snapshot; pending archive beats active snapshot',()=>{
  let current=commit(project(),(d,e)=>D.archiveItem(d,e,'p'));
  const remote=project().items;
  assert.equal(D.merge(current,{items:remote,archivedItems:[],covered_operation_ids:[]}).items.project.length,0);
  const snapshot={items:empty().items,archivedItems:current.archivedItems,covered_operation_ids:current.outbox.map(o=>o.operation_id)};
  current.archivedItems[0].status='已归档';
  current=commit(current,(d,e)=>D.restoreItem(d,e,'p'),{getItem:()=>JSON.stringify(current),setItem(){}});
  const next=D.merge(current,snapshot);assert.equal(next.items.project.length,1);assert.equal(next.archivedItems.length,0);
});

test('preview stale after another write cannot silently import duplicate titles',()=>{
  const data=empty(), rows=D.prepareImport('later',data);
  data.items.next.push({id:'another',title:'later'});
  assert.throws(()=>commit(data,(d,e)=>D.importRows(d,e,rows,()=> 'new')),/重新预览/);
});

test('moving between compatible bags preserves progress instead of resetting it',()=>{
  const data=empty();data.items.next=[{id:'n',title:'work',status:'推进中'}];
  const next=commit(data,(d,e)=>D.moveItem(d,e,'n','project'));
  assert.equal(next.items.project[0].status,'推进中');
  assert.equal(next.items.project[0].history.at(-1).previousStatus,'推进中');
});
