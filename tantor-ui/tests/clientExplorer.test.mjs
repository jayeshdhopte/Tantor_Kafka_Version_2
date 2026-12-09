import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import vm from 'node:vm';
import React from 'react';
import ts from 'typescript';
const require = createRequire(import.meta.url);
function expand(node) {
 if (!node || typeof node !== 'object') return [];
 if (Array.isArray(node)) return node.flatMap(expand);
 if (typeof node.type === 'function') return expand(node.type(node.props));
 return [node, ...expand(node.props?.children)];
}
function text(node) { if (node == null || typeof node === 'boolean') return ''; if (Array.isArray(node)) return node.map(text).join(''); return typeof node === 'object' ? text(node.props?.children) : String(node); }
async function harness(consumers) {
 const values=[],effects=[], requests=[],intervals=[]; let cursor=0;
 const source=readFileSync(new URL('../src/pages/ClientExplorer.tsx',import.meta.url),'utf8');
 const compiled=ts.transpileModule(source,{compilerOptions:{module:ts.ModuleKind.CommonJS,target:ts.ScriptTarget.ES2022,jsx:ts.JsxEmit.ReactJSX}}).outputText;
 const mocks={react:{...React,useState:initial=>{const i=cursor++;if(!(i in values))values[i]=initial;return [values[i],next=>{values[i]=typeof next==='function'?next(values[i]):next;}];},useRef:()=>({current:null}),useEffect:fn=>effects.push(fn)},'react-router-dom':{useLocation:()=>({pathname:consumers?'/consumers':'/producers'}),useNavigate:()=>()=>{},Link:props=>React.createElement('a',props,props.children)},'./ClientExplorer.css':{}};
 const cluster={id:'cluster-a',name:'Alpha',status:'SUCCESS'};
 const context=vm.createContext({exports:{},AbortController,URL,Blob,console,require:n=>mocks[n]??require(n),setInterval:(fn,ms)=>{intervals.push(ms);return 7;},clearInterval:()=>{},fetch:async(url)=>{
  requests.push(url);
  if(url==='/api/v1/ui/clusters')return {ok:true,json:async()=>[cluster]};
  if(url.includes('/consumer-groups?'))return {ok:true,json:async()=>({content:[{groupId:'group-1',state:'Stable',membersCount:1,totalLag:7,coordinatorId:2}],hasNext:false})};
  if(url.endsWith('/consumer-groups/group-1'))return {ok:true,json:async()=>({groupId:'group-1',state:'Stable',coordinatorId:2,members:[{memberId:'m1',clientId:'consumer-a',host:'/192.0.2.4',partitions:[{topic:'orders',partition:0,currentOffset:42,lag:7},{topic:'audit',partition:0,currentOffset:10,lag:0}]}]})};
  if(url.includes('/topics?page=0'))return {ok:true,json:async()=>({content:[{name:'orders'}],hasNext:true})};
  if(url.includes('/topics?page=1'))return {ok:true,json:async()=>({content:[{name:'audit'}],hasNext:false})};
  if(url.endsWith('/producers'))return {ok:true,json:async()=>({status:'AVAILABLE',producers:[{clientIp:'192.0.2.3',clientId:'producer-a',lastSeen:'2026-12-02T10:00:00Z'}]})};
  throw Error('Unexpected URL '+url);
 }});
 vm.runInContext(compiled,context);
 const render=()=>{cursor=0;return expand(context.exports.ClientExplorer());};
 render();const cleanup=effects[3](); // the data-loading effect follows resets and modal handling
 await new Promise(setImmediate);
 return {render,requests,intervals,cleanup};
}
test('global producers read every topic page, filter addresses, and group observations by producer',async()=>{
 const h=await harness(false);let nodes=h.render();
 assert(h.requests.some(url=>url.includes('/topics?page=1')));
 assert.equal(nodes.filter(n=>n.type==='tbody')[0].props.children[0].length,2);
 nodes.find(n=>n.type==='button'&&text(n)==='By Producer').props.onClick();nodes=h.render();
 assert.equal(nodes.filter(n=>n.type==='tbody')[0].props.children[0].length,1);
 nodes.find(n=>n.type==='input'&&n.props.placeholder==='Search client IP').props.onChange({target:{value:'192.0.2.99'}});
 assert(text(h.render()).includes('No matching clients.'));
 assert.equal(h.intervals[0],30000);h.cleanup();
});
test('consumer group view preserves Kafka state/count/lag and expands normalized client addresses',async()=>{
 const h=await harness(true);let nodes=h.render();
 assert(text(nodes).includes('group-1'));assert(text(nodes).includes('Stable'));
 nodes.find(n=>n.type==='button'&&n.props['aria-label']?.startsWith('Expand')).props.onClick();nodes=h.render();
 assert(text(nodes).includes('192.0.2.4'));assert(text(nodes).includes('42'));
 nodes.find(n=>n.type==='button'&&text(n)==='By Consumer').props.onClick();nodes=h.render();
 assert.equal(nodes.filter(n=>n.type==='tbody')[0].props.children[0].length,1);
 h.cleanup();
});
