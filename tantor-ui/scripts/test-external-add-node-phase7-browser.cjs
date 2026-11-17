// Actual Audit UI with labelled external Add Node fixtures; no cluster is changed.
const {chromium}=require(process.env.PLAYWRIGHT_MODULE||'playwright');
const assert=require('node:assert/strict'),fs=require('node:fs'),path=require('node:path');
(async()=>{
 const origin=process.env.ADD_NODE_TEST_URL||'http://127.0.0.1:5193';
 const output=process.env.EXTERNAL_ADD_NODE_DEMO_DIR||path.resolve(__dirname,'../../../ui-verification/external-add-node-phase7-demo');fs.mkdirSync(output,{recursive:true});
 const source=await(await fetch(origin+'/src/pages/ExternalClusterAddNode.tsx')).text();
 const react=source.match(/"([^" ]*react\.js[^" ]*)"/)?.[1];assert(react);
 const browser=await chromium.launch({headless:true,...(process.env.CHROME_EXECUTABLE?{executablePath:process.env.CHROME_EXECUTABLE}:{})});
 const context=await browser.newContext({viewport:{width:1440,height:1100}});let unavailable=false,reads=0;const errors=[];
 const events=[['ACCEPTED','BROKER','PENDING'],['RECOVERY_REQUIRED','CONTROLLER','FAILED'],['RESUME_REQUESTED','SEPARATE','PENDING'],['VERIFIED','SEPARATE','SUCCESS']].map(([action,layout,status],i)=>({id:'fixture-'+i,actor:i===2?'recovery-operator':'operator',category:'CLUSTER_CHANGE',action:'EXTERNAL_ADD_NODE_'+action,resourceType:'EXTERNAL_ADD_NODE',resourceId:'operation-'+i,resource:'External Phase 7 - TEST DATA',clusterId:'platform-cluster-fixture',kafkaClusterId:'DcrFbOf_S7WbFGoCwifutA',status,createdAt:new Date(Date.now()-i*1000).toISOString(),origin:'EXTERNAL_ADD_NODE',details:{schemaVersion:'external-add-node-audit/v1',external:true,operationId:'operation-'+i,jobId:'job-'+i,layout,nodeId:layout==='BROKER'?2:102,brokerNodeId:layout==='SEPARATE'?2:null,state:action==='VERIFIED'?'SUCCEEDED':action,generation:i===2?1:0,requestedBy:'operator'}}));
 try {
  await context.route('**/src/main.tsx*',route=>route.fulfill({contentType:'application/javascript',body:`import '/src/index.css';import React from '${react}';import ReactDOM from '${react.replace('/react.js','/react-dom_client.js')}';import{AuditLogs}from '/src/pages/AuditLogs.tsx';ReactDOM.createRoot(document.getElementById('root')).render(React.createElement(AuditLogs));`}));
  await context.route('**/api/**',route=>{assert.equal(route.request().method(),'GET','Audit review cannot mutate a cluster');assert(new URL(route.request().url()).pathname==='/api/v1/ui/audit');reads++;return unavailable?route.fulfill({status:503,json:{message:'Fixture unavailable'}}):route.fulfill({json:{events,page:0,size:500,total:events.length,totalPages:1}});});
  const page=await context.newPage();page.on('pageerror',e=>errors.push(e.message));await page.goto(origin+'/audit');
  for(const name of ['Accepted','Recovery Required','Resume Requested','Verified'])await page.getByText('External Add Node '+name,{exact:true}).waitFor();
  await page.getByText('recovery-operator',{exact:true}).waitFor();assert.equal(await page.locator('tbody tr').count(),4);
  await page.screenshot({path:path.join(output,'01-external-lifecycle-audit-fixtures.png'),fullPage:true});
  await page.getByPlaceholder('Search configs...').fill('operation-3');await page.getByRole('button',{name:'Apply Filter',exact:true}).click();assert.equal(await page.locator('tbody tr').count(),1);await page.getByText('External Add Node Verified',{exact:true}).waitFor();
  await page.screenshot({path:path.join(output,'02-parent-operation-filter-fixtures.png'),fullPage:true});
  await page.getByRole('button',{name:'Reset',exact:true}).click();assert.equal(await page.locator('tbody tr').count(),4);
  unavailable=true;await page.getByTitle('Refresh',{exact:true}).last().click();await page.getByText('Audit services are unavailable.',{exact:true}).waitFor();assert.equal(await page.locator('tbody tr').count(),0);
  unavailable=false;await page.getByTitle('Refresh',{exact:true}).last().click();await page.getByText('External Add Node Verified',{exact:true}).waitFor();assert.deepEqual(errors,[]);
  const result={fixtureOnly:true,liveAcceptance:false,passed:['Accepted/recovery/resume/verified lifecycle events render in the actual Audit UI','Original requester and recovery operator are visible','Parent operation IDs filter the audit history','Unavailable audits show an error and clear stale rows','Refresh restores read-only audit history without mutation requests'],reads};fs.writeFileSync(path.join(output,'acceptance.json'),JSON.stringify(result,null,2));console.log(JSON.stringify(result,null,2));
 } finally {await context.close();await browser.close();}
})().catch(error=>{console.error(error);process.exit(1);});
