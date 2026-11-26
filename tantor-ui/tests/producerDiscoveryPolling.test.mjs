import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';
import ts from 'typescript';

test('producer observations refresh without overlap and stop when the tab unmounts', async () => {
  const text = readFileSync(new URL('../src/pages/TopicDetails.tsx', import.meta.url), 'utf8');
  const file = ts.createSourceFile('TopicDetails.tsx', text, ts.ScriptTarget.Latest, true, ts.ScriptKind.TSX);
  const component = file.statements.find(node => ts.isFunctionDeclaration(node) && node.name?.text === 'TopicProducers');
  let effect;
  function visit(node) {
    if (ts.isCallExpression(node) && node.expression.getText(file) === 'useEffect') effect = node.arguments[0];
    ts.forEachChild(node, visit);
  }
  visit(component);
  const compiled = ts.transpileModule(`const run = ${effect.getText(file)};`, { compilerOptions: { target: ts.ScriptTarget.ES2022 } }).outputText;
  let tick, resolve, calls = 0, error, snapshot, cleared = false, signal;
  const context = vm.createContext({
    AbortController, baseUrl: '/api/topic',
    fetch: async (url, options) => {
      assert.equal(url, '/api/topic/producers');
      signal = options.signal;
      calls++;
      return await new Promise(done => { resolve = done; });
    },
    setInterval: (callback, ms) => { tick = callback; assert.equal(ms, 15000); return 42; },
    clearInterval: id => { assert.equal(id, 42); cleared = true; },
    setSnapshot: value => { snapshot = value; }, setError: value => { error = value; },
    setLoading: () => {}, responseError: async () => 'temporary failure',
  });
  vm.runInContext(compiled + '\nglobalThis.cleanup = run();', context);
  assert.equal(calls, 1);
  tick();
  assert.equal(calls, 1);
  resolve({ ok: false });
  await new Promise(setImmediate);
  assert.equal(error, 'temporary failure');
  tick();
  assert.equal(calls, 2);
  resolve({ ok: true, json: async () => ({ producers: [{ clientIp: '192.0.2.1' }] }) });
  await new Promise(setImmediate);
  assert.equal(snapshot.producers[0].clientIp, '192.0.2.1');
  assert.equal(error, '');
  context.cleanup();
  assert(cleared);
  assert(signal.aborted);
});
