// Fixture demonstration of the real React page. Does not claim live Kafka acceptance.
const { chromium } = require(process.env.PLAYWRIGHT_MODULE || 'playwright');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
(async () => {
 const origin=process.env.ADD_NODE_TEST_URL||'http://127.0.0.1:5193';
 const output=process.env.EXTERNAL_ADD_NODE_DEMO_DIR||path.resolve(__dirname,'../../../ui-verification/external-add-node-phase2-demo');fs.mkdirSync(output,{recursive:true});
 const source=await(await fetch(origin+'/src/pages/ExternalClusterAddNode.tsx')).text();
 const dep=name=>source.match(new RegExp('"([^" ]*/'+name+'\\.js[^" ]*)"'))?.[1];
 const react=dep('react'),router=dep('react-router-dom');assert(react&&router);
 const browser=await chromium.launch({headless:true,...(process.env.CHROME_EXECUTABLE?{executablePath:process.env.CHROME_EXECUTABLE}:{})});
 const context=await browser.newContext({viewport:{width:1440,height:1100}});
 const results=[];let mode='FAIL',posts=0,otherMutations=0,stagePosts=0,body,preview;
 const check=(code,status,observed)=>({code,name:({C15:'Package SHA-256',B01:'Proposed broker identity',B02:'Broker storage layout'})[code]||'Live readiness observation',status,expected:'Current measured evidence',observed,remedy:status==='PASS'?'':'Resolve the difference and rerun checks.'});
 const newPreview=()=>({id:'preview-fixture',contextHash:'a'.repeat(64),status:['FAIL','MISSING'].includes(mode)?'BLOCKED':'PASS',expiresAt:new Date(Date.now()+(mode==='EXPIRED'?500:120000)).toISOString(),checks:[...['C09','C12','C13'].map(code=>check(code,'PASS','Fresh host')),check('C14',mode==='MISSING'?'FAIL':'PASS','Package cache'),check('B01',mode==='FAIL'?'FAIL':'PASS','Reserved identity check'),check('B02',mode==='FAIL'?'FAIL':'PASS','Storage layout check'),check('C01','PASS','Existing cluster ID verified'),check('C02','PASS',{voterCount:3}),check('RACK','PASS','Candidate matches the live rack policy.'),check('C15',mode==='FAIL'?'FAIL':'PASS',mode==='FAIL'?'Checksum mismatch — TEST DATA':'Approved SHA-256 verified — TEST DATA')],deploymentEnabled:false});
 try {
  await context.route('**/src/main.tsx*',route=>route.fulfill({contentType:'application/javascript',body:`import '/src/index.css';import React from '${react}';import ReactDOM from '${react.replace('/react.js','/react-dom_client.js')}';import{BrowserRouter,Routes,Route}from '${router}';import{AuthContext}from '/src/contexts/authContextDef.ts';import{ExternalClusterAddNode}from '/src/pages/ExternalClusterAddNode.tsx';ReactDOM.createRoot(document.getElementById('root')).render(React.createElement(AuthContext.Provider,{value:{decodedToken:{roles:['admin']}}},React.createElement(BrowserRouter,null,React.createElement(Routes,null,React.createElement(Route,{path:'/external-clusters/:id/add-node',element:React.createElement(ExternalClusterAddNode)})))));`}));
  await context.route('**/api/**',async route=>{
   const request=route.request(),url=new URL(request.url());
   if(request.method()==='POST'&&url.pathname.endsWith('/add-node/readiness')) {
    posts++;body=request.postDataJSON();preview=newPreview();await new Promise(resolve=>setTimeout(resolve,250));return route.fulfill({json:preview});
   }
   if(request.method()==='POST'&&url.pathname.endsWith('/preview-fixture/stage-package')) {
    stagePosts++; return route.fulfill({json:{id:'stage-fixture',status:'PENDING',message:'Staging'}});
   }
   if(url.pathname.endsWith('/package-stage/stage-fixture')) {
    mode='PASS'; return route.fulfill({json:{id:'stage-fixture',status:'SUCCESS',message:'Staged'}});
   }
   if(url.pathname.endsWith('/add-node/broker-review/preview-fixture'))return route.fulfill({json:{previewId:preview.id,contextHash:preview.contextHash,expiresAt:preview.expiresAt,proposedPlan:{nodeId:2,kafkaClusterId:'existing-kafka-id',kafkaVersion:'4.3.0'},planDigest:'c'.repeat(64),serviceName:'broker.service',configPath:'/opt/tantor/kafka/config/broker.properties',executionEnabled:false,blockers:['External execution release gate is held — TEST DATA']}});
   if(request.method()==='POST'&&url.pathname.endsWith('/add-node/port-checks')) {
    assert.deepEqual(request.postDataJSON(),{agentId:'candidate',hostIp:'192.0.2.10',ports:[19092]});
    return route.fulfill({json:{id:'port-fixture',status:'PENDING'}});
   }
   if(url.pathname.endsWith('/port-checks/port-fixture'))return route.fulfill({json:{id:'port-fixture',status:'SUCCESS',unavailablePorts:[19092]}});
   if(request.method()!=='GET'){otherMutations++;return route.fulfill({status:500,json:{message:'Unexpected mutation'}});}
   if(url.pathname.endsWith('/jobs/active-clusters'))return route.fulfill({json:[]});
   if(url.pathname.endsWith('/add-node/readiness/preview-fixture'))return route.fulfill({json:mode==='STALE'?{...preview,status:'STALE'}:preview});
   if(url.pathname.endsWith('/external-clusters/agents'))return route.fulfill({json:[{id:'candidate',hostname:'Candidate — TEST DATA',ipAddresses:'["192.0.2.10"]',version:'3.4.0-fixture-an.1',fresh:true,status:'ONLINE',lastHeartbeat:new Date().toISOString()}]});
   if(url.pathname.endsWith('/external-clusters'))return route.fulfill({json:[{id:'demo',name:'External Phase 2 — TEST DATA',clusterId:'existing-kafka-id',kafkaVersion:'4.3.0',kafkaMode:'KRaft'}]});
   return route.fulfill({status:500,json:{message:'Unexpected fixture route'}});
  });
  const page=await context.newPage();const errors=[];page.on('pageerror',error=>errors.push(error.message));
  await page.goto(origin+'/external-clusters/demo/add-node');assert.equal(await page.getByLabel('Cluster ID',{exact:true}).inputValue(),'existing-kafka-id');await page.getByLabel('Target external host',{exact:true}).selectOption('candidate');await page.getByRole('button',{name:'Preview',exact:true}).click();
  const next=page.getByRole('button',{name:'Deploy broker',exact:true});assert(await next.isDisabled());results.push('Missing evidence blocks progression');
  await page.getByRole('button',{name:/^Run Precheck/}).click();await page.getByRole('progressbar',{name:'Add Node precheck'}).waitFor();await page.getByRole('status').filter({hasText:/^Running precheck$/}).waitFor();await page.getByRole('alert').filter({hasText:'Precheck blocked. Package SHA-256.'}).waitFor();assert.equal(await page.getByText('Controllers',{exact:true}).count(),0);assert.equal(await page.getByText(/Proposed broker identity|Broker storage layout/).count(),0);assert.equal(await page.getByRole('button',{name:'Run controller checks',exact:true}).count(),0);assert(await next.isDisabled());assert.equal(body.agentId,'candidate');assert.equal(body.hostIp,'192.0.2.10');assert.equal(body.deploymentSettings.brokerHeapXmx,'1G');results.push('Real API contract submitted; failed checksum displayed and blocks');
  assert.equal(await page.getByLabel('Broker rack',{exact:true}).count(),0);
  assert.equal(Object.hasOwn(body,'brokerRack'),false);
  assert.equal(await page.getByText('Candidate matches the live rack policy.',{exact:true}).count(),0);
  results.push('Rack handling stays in the backend without a wizard field or successful check row');
  await page.screenshot({path:path.join(output,'01-failed-checks-test-data.png'),fullPage:true});
  mode='MISSING';await page.getByRole('button',{name:/^Run Precheck/}).click();
  const stage=page.getByRole('button',{name:'Stage Kafka package',exact:true});
  await stage.waitFor();assert.equal(stagePosts,0);assert(await next.isDisabled());
  await stage.click();await page.getByText('Staging the approved Kafka package',{exact:false}).waitFor();
  await page.getByText('Precheck passed.',{exact:false}).waitFor();assert.equal(stagePosts,1);
  results.push('Package staging requires explicit action and reruns readiness at completion');await page.getByText('External execution release gate is held — TEST DATA',{exact:true}).waitFor();assert.equal(await page.getByText('Broker node ID',{exact:true}).count(),0);assert(await next.isDisabled());results.push('Current PASS loads the broker plan while the release gate still blocks deployment');
  await page.getByRole('button',{name:'Back',exact:true}).click();
  const radios=page.getByRole('radio');assert(await radios.nth(1).isEnabled());assert(await radios.nth(2).isEnabled());
  await page.getByLabel('Artifacts Directory',{exact:true}).fill('/srv/tantor/artifacts');
  const configure=page.getByRole('button',{name:'Config',exact:true});
  const previewButton=page.getByRole('button',{name:'Preview',exact:true});
  const dataDirectory=page.getByRole('textbox',{name:'Broker Data Directory',exact:true});
  assert((await configure.boundingBox()).y>(await dataDirectory.boundingBox()).y);
  assert((await configure.boundingBox()).y<(await previewButton.boundingBox()).y);
  await configure.click();
  const config = page.getByRole('dialog',{name:'Kafka configuration'});
  assert.equal(await config.getByLabel('Broker Max Heap',{exact:true}).count(),0);
  assert.equal(await config.getByRole('button',{name:'controller.properties',exact:true}).count(),0);
  await config.getByRole('button',{name:'Cancel',exact:true}).click();
  await page.getByRole('button',{name:'Node Configuration',exact:true}).click();
  const node = page.getByRole('dialog',{name:'Node configuration'});
  await node.getByLabel('Candidate address',{exact:true}).fill('192.0.2.20');
  await node.getByRole('button',{name:'Use 192.0.2.10',exact:true}).click();
  assert.equal(await node.getByLabel('Candidate address',{exact:true}).inputValue(),'192.0.2.10');
  await node.getByLabel('Broker Max Heap',{exact:true}).fill('2G');
  await node.getByLabel('Broker Port',{exact:true}).fill('19092');
  const bounds = await node.boundingBox();
  assert(Math.abs(bounds.x + bounds.width / 2 - page.viewportSize().width / 2) < 2);
  assert(Math.abs(bounds.y + bounds.height / 2 - page.viewportSize().height / 2) < 2);
  await page.screenshot({path:path.join(output,'configuration.png')});
  await node.getByRole('button',{name:'Save',exact:true}).click();
  await page.getByRole('button',{name:'Check Ports',exact:true}).click();
  await page.getByRole('alert').filter({hasText:'Ports unavailable: 19092.'}).waitFor();
  results.push('External Check Ports reports the selected listener conflict without running readiness');
  await page.getByRole('button',{name:'Preview',exact:true}).click();
  assert(await next.isDisabled());await page.getByText('Precheck has not run.',{exact:true}).waitFor();results.push('Changing a profile requires a fresh precheck');
  await page.getByRole('button',{name:'Run Precheck',exact:true}).click();await page.getByText('Precheck passed.',{exact:false}).waitFor();assert.equal(body.deploymentSettings.brokerHeapXmx,'2G');assert.equal(body.parcelDir,'/srv/tantor/artifacts');assert.equal(body.brokerPort,19092);assert.equal(body.deploymentSettings.javaHome,undefined);
  await page.screenshot({path:path.join(output,'02-review-deployment-disabled-test-data.png'),fullPage:true});
  mode='EXPIRED';await page.getByRole('button',{name:'Run Precheck Again',exact:true}).click();await page.getByText('Precheck expired. Run it again before deploying.',{exact:false}).waitFor();assert(await next.isDisabled());results.push('Elapsed expiry blocks without waiting for a server refresh');
  mode='PASS';await page.getByRole('button',{name:'Run Precheck Again',exact:true}).click();await page.getByText('Precheck passed.',{exact:false}).waitFor();mode='STALE';await page.getByText('Precheck expired. Run it again before deploying.',{exact:false}).waitFor({timeout:10000});assert(await next.isDisabled());results.push('Server context invalidation removes PASS');
  await page.getByRole('button',{name:'Refresh inventory',exact:true}).click();assert.equal(await page.getByLabel('Target external host',{exact:true}).inputValue(),'');results.push('Inventory refresh clears candidate and evidence');
  assert.equal(otherMutations,0);assert.equal(errors.length,0,errors.join('\n'));results.push('Readiness and explicit package staging only; no deployment requests or React errors');
  fs.writeFileSync(path.join(output,'acceptance.json'),JSON.stringify({fixtureOnly:true,liveAcceptance:false,passed:results,readinessPosts:posts,otherMutations},null,2));console.log(JSON.stringify({passed:results.length,readinessPosts:posts,otherMutations,output},null,2));
 }finally{await context.close();await browser.close();}
})().catch(error=>{console.error(error);process.exit(1);});
