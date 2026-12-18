const test = require('node:test');
const assert = require('node:assert/strict');
const { commit, merge } = require('../local-data.js');
const empty = () => ({items:{next:[],project:[],wish:[],maybe:[]}, outbox:[], installId:'test', revision:0});
function memory() { let raw=null; return {getItem:()=>raw, setItem:(_,v)=>{raw=v;}}; }
const create = (d, enqueue) => {
  d.items.project.push({id:'p',title:'project',blocks:[{id:'b',text:'block'}]});
  enqueue({operation_type:'upsert',local_id:'p',payload:{title:'project'}});
  enqueue({operation_type:'upsert_block',local_id:'b',payload:{parent_local_id:'p',content:'block'}});
};
test('one commit stores parent, children and all operations together; immediate reload is complete',()=>{
  const storage=memory(), original=empty();
  const next=commit(original,create,storage,'k');
  assert.equal(original.items.project.length,0);
  const restarted=JSON.parse(storage.getItem('k'));
  assert.equal(restarted.outbox.length,2);
  assert.equal(restarted.items.project[0].blocks.length,1);
  assert.deepEqual(restarted,next);
  assert.deepEqual(next.outbox.map(o=>o.sequence_id),[1,2]);
});
test('storage failure publishes neither changed object nor queue',()=>{
  const original=empty(), storage={getItem:()=>null,setItem:()=>{throw Error('quota');}};
  assert.throws(()=>commit(original,create,storage,'k'),/quota/);
  assert.deepEqual(original,empty());
});
test('exception in transaction leaves durable state untouched',()=>{
  const storage=memory();
  assert.throws(()=>commit(empty(),(d,e)=>{create(d,e);throw Error('abort');},storage,'k'));
  assert.equal(storage.getItem('k'),null);
});
test('stable operation identity and local sequence survive reload',()=>{
  const storage=memory(); const first=commit(empty(),create,storage,'k');
  const next=commit(JSON.parse(storage.getItem('k')),(d,e)=>e({local_id:'p'}),storage,'k');
  assert.equal(next.outbox[0].operation_id,first.outbox[0].operation_id);
  assert.equal(next.outbox[2].sequence_id,3);
});
test('stale tab cannot overwrite newer committed state',()=>{
  const storage=memory(), first=empty();commit(first,create,storage,'k');
  assert.throws(()=>commit(first,()=>{},storage,'k'),/另一个页面/);
});
test('remote snapshot protects dirty parent while accepting clean changes and deletes',()=>{
  const current=empty();current.items.project=[{id:'p',title:'local',blocks:[{id:'b'}]}];
  current.items.next=[{id:'clean',title:'old'}, {id:'deleted'}];
  current.outbox=[{operation_id:'new',local_id:'b',payload:{parent_local_id:'p'}}];
  const remote=empty().items;remote.project=[{id:'p',title:'remote',blocks:[]}];remote.next=[{id:'clean',title:'new'}, {id:'added'}];
  const result=merge(current,{items:remote,covered_operation_ids:[]});
  assert.equal(result.items.project[0].title,'local');
  assert.deepEqual(result.items.next.map(i=>i.id),['clean','added']);
});
test('cached snapshot cannot acknowledge a later edit',()=>{
  const current=empty();current.items.next=[{id:'p',title:'new'}];
  current.outbox=[{operation_id:'first',local_id:'p'},{operation_id:'second',local_id:'p'}];
  const remote=empty().items;remote.next=[{id:'p',title:'old'}];
  const result=merge(current,{items:remote,covered_operation_ids:['first']});
  assert.equal(result.items.next[0].title,'new');
  assert.deepEqual(result.outbox.map(o=>o.operation_id),['second']);
});
test('pending archive remains invisible; ack accepts remote removal',()=>{
  const current=empty();current.outbox=[{operation_id:'archive',local_id:'p',operation_type:'archive'}];
  const remote=empty().items;remote.next=[{id:'p'}];
  assert.equal(merge(current,{items:remote,covered_operation_ids:[]}).items.next.length,0);
  assert.equal(merge(current,{items:empty().items,covered_operation_ids:['archive']}).outbox.length,0);
});
test('invalid remote snapshot cannot replace local data',()=>{
  const current=empty();assert.throws(()=>merge(current,{items:{},covered_operation_ids:[]}));
  assert.deepEqual(current,empty());
});
test('cloud conflict releases stale outbox, displays Feishu version and retains unsent copy',()=>{
  const current=empty();current.items.next=[{id:'p',title:'local attempt'}];
  current.outbox=[{operation_id:'conflict',local_id:'p',payload:{title:'local attempt'}}];
  const remote=empty().items;remote.next=[{id:'p',title:'from Feishu'}];
  const next=merge(current,{items:remote,covered_operation_ids:[],conflicted_operations:[{operation_id:'conflict',local_id:'p',payload:{title:'local attempt'},last_error:'cloud changed'}]});
  assert.equal(next.items.next[0].title,'from Feishu');assert.equal(next.outbox.length,0);
  assert.equal(next.syncConflicts[0].payload.title,'local attempt');
});
