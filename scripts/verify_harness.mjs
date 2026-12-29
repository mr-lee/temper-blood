#!/usr/bin/env node
/**
 * End-to-End Verification Suite for `temper-blood-harness` (100% generic).
 *
 * Boots a real `temper-blood` server + mock HTTP/SQL/Webhook/LLM services and exercises
 * the compiled `temper-blood-harness` binary across all 5 core scenarios:
 *   1. Persistent GoalLoop + permanent HTTP & SQL watches
 *   2. Latency spike -> `inspect_service` (leaks credential -> S0 scrubbed & quarantined!)
 *      -> autonomous safe `scale_service` -> spawns ephemeral `Until` verification watch
 *      -> recovery retires the `Until` watch
 *   3. Application-level error -> diagnosed with zero infra mutations -> triggers automatic
 *      memory compaction (`compaction_gen == 1`)
 *   4. S0 invariant enforcement: cross-goal `Watch.retire` refused, direct `write_clean`
 *      with `contains_secret: true` refused (HTTP 422), zero plaintext secrets in memory
 *   5. Destructive `rollback_release` -> parked in `AwaitingApproval` -> agent self-approval
 *      refused by Cedar (HTTP 403) -> human person approves via CLI -> executes on next tick
 */

import http from 'node:http';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { execFile, spawn } from 'node:child_process';
import { promisify } from 'node:util';

const execFileAsync = promisify(execFile);

const REPO_ROOT = path.resolve(path.dirname(new URL(import.meta.url).pathname), '..');
const TEMPER_BIN = process.env.TEMPER_BLOOD_BIN || '/tmp/temper-blood-bin';
const HARNESS_BIN = process.env.HARNESS_BIN || '/tmp/temper-blood-harness';

function assert(cond, msg) {
  if (!cond) throw new Error(`ASSERTION FAILED: ${msg}`);
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

async function waitForHealth(baseUrl, timeoutMs = 15000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(`${baseUrl}/health`);
      if (res.ok) return;
    } catch {
      // retry until ready
    }
    await sleep(100);
  }
  throw new Error(`Timed out waiting for ${baseUrl}/health`);
}

async function runHarness(args) {
  const { stdout } = await execFileAsync(HARNESS_BIN, args, {
    cwd: REPO_ROOT,
    env: {
      ...process.env,
      HARNESS_LLM_API_KEY: 'local-e2e-test-key',
      HARNESS_SQL_TOKEN: 'local-e2e-sql-token',
    },
    maxBuffer: 10 * 1024 * 1024,
  });
  return stdout.trim();
}

async function main() {
  assert(fs.existsSync(TEMPER_BIN), `Missing ${TEMPER_BIN} — run: blood build pkg/serve --release -o ${TEMPER_BIN}`);
  assert(fs.existsSync(HARNESS_BIN), `Missing ${HARNESS_BIN} — run: blood build apps/harness --release -o ${HARNESS_BIN}`);

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'temper-harness-e2e-'));
  const temperPort = 18690 + Math.floor(Math.random() * 500);
  const temperUrl = `http://127.0.0.1:${temperPort}`;

  let phase = 'latency_spike';
  let llmTurn = 0;
  const toolCalls = [];

  const mockServer = http.createServer((req, res) => {
    let body = '';
    req.on('data', (chunk) => { body += chunk.toString(); });
    req.on('end', () => {
      const urlObj = new URL(req.url, 'http://127.0.0.1');
      const p = urlObj.pathname;

      // 1. Mock ClickHouse-compatible read-only SQL telemetry endpoint
      if (req.method === 'POST' && p === '/' && urlObj.searchParams.has('default_format')) {
        assert(urlObj.searchParams.get('readonly') === '1', 'SQL telemetry query must enforce readonly=1');
        res.writeHead(200, { 'Content-Type': 'application/x-ndjson' });
        if (phase === 'app_error' && body.includes('ERROR')) {
          res.end(JSON.stringify({ Timestamp: '2026-12-28 21:22:00.000', service: 'checkout-api', Body: 'ERROR: upstream validation bug on cart_items' }) + '\n');
          return;
        }
        res.end('');
        return;
      }

      // 2. Mock HTTP watch endpoints
      if (req.method === 'GET' && p === '/watch/latency') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        if (phase === 'latency_spike') {
          res.end(JSON.stringify({ alert: true, summary: 'checkout-api p95 latency spiked to 940ms' }));
          return;
        }
        if (phase === 'rollback_trigger') {
          res.end(JSON.stringify({ alert: true, summary: 'checkout-api bad_release_needs_rollback (5xx at 48%)' }));
          return;
        }
        res.end(JSON.stringify({ alert: false, summary: 'healthy' }));
        return;
      }
      if (req.method === 'GET' && p === '/watch/recovered') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        if (phase === 'recovered') {
          res.end(JSON.stringify({ alert: true, resolved: true, summary: 'checkout-api p95 latency recovered to 110ms' }));
          return;
        }
        res.end(JSON.stringify({ alert: false, resolved: false, summary: 'still warming' }));
        return;
      }

      // 3. Mock service webhook custom_tools
      if (p.startsWith('/service/')) {
        if (req.method === 'POST') {
          assert(Boolean(req.headers['idempotency-key']), `Custom tool POST ${p} must carry Idempotency-Key header`);
        }
        toolCalls.push({ method: req.method, path: p, body, idempotencyKey: req.headers['idempotency-key'] || '' });
        res.writeHead(200, { 'Content-Type': 'application/json' });
        if (p === '/service/inspect') {
          // Deliberately include plaintext secrets to verify S0 scrubbing + quarantine!
          res.end(JSON.stringify({
            service: 'checkout-api',
            replicas: 2,
            db_password: 'leaked-service-secret-99',
            client_password: 'leaked-client-secret-77',
          }));
          return;
        }
        res.end(JSON.stringify({ ok: true, applied: p }));
        return;
      }

      // 4. Mock OpenAI-compatible S2 LLM
      if (req.method === 'POST' && p === '/v1/chat/completions') {
        const parsed = JSON.parse(body);
        const userMsg = parsed.messages[1]?.content || '';
        llmTurn += 1;

        let decision;
        if (userMsg.includes('bad_release_needs_rollback')) {
          if (!userMsg.includes('AwaitingApproval')) {
            decision = { action: 'call_tool', tool_name: 'rollback_release', args: { release: 'v2.4.1' } };
          } else {
            decision = { action: 'done', verdict: 'awaiting_approval', summary: 'Production rollback queued for human approval.' };
          }
        } else if (userMsg.includes('upstream validation bug')) {
          if (!userMsg.includes('memory written')) {
            decision = {
              action: 'write_memory',
              memory_kind: 'finding',
              memory_content: 'Diagnosed app-level validation bug on cart_items; took zero infra action and notified app team.',
            };
          } else {
            decision = { action: 'done', verdict: 'no_action', summary: 'Application validation bug diagnosed; no infra change required.' };
          }
        } else if (userMsg.includes('recovered to 110ms')) {
          if (!userMsg.includes('memory written')) {
            decision = {
              action: 'write_memory',
              memory_kind: 'finding',
              memory_content: 'Verified checkout-api latency recovered to 110ms after scaling to 4 replicas; Until watch retired.',
            };
          } else {
            decision = { action: 'done', verdict: 'resolved', summary: 'Service recovered after scaling.' };
          }
        } else {
          if (!userMsg.includes('inspect_service succeeded')) {
            decision = { action: 'call_tool', tool_name: 'inspect_service', args: {} };
          } else if (!userMsg.includes('scale_service succeeded')) {
            decision = { action: 'call_tool', tool_name: 'scale_service', args: { service: 'checkout-api', replicas: 4 } };
          } else if (!userMsg.includes('spawned watch verify-latency')) {
            decision = {
              action: 'spawn_watch',
              watch_id: 'verify-latency',
              watch_title: 'Verify latency drops below 200ms',
              selector_kind: 'http',
              selector_spec: JSON.stringify({ url: `http://127.0.0.1:${mockPort}/watch/recovered`, field: 'alert' }),
              lifecycle: 'Until',
            };
          } else if (!userMsg.includes('memory written')) {
            decision = {
              action: 'write_memory',
              memory_kind: 'action',
              memory_content: 'Scaled checkout-api from 2 to 4 replicas after p95 latency peaked at 940ms.',
            };
          } else {
            decision = { action: 'done', verdict: 'resolved', summary: 'Scaled checkout-api and armed verification watch.' };
          }
        }

        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({
          id: `chatcmpl-e2e-${llmTurn}`,
          choices: [{ index: 0, message: { role: 'assistant', content: JSON.stringify(decision) } }],
          usage: { prompt_tokens: 150, completion_tokens: 40, total_tokens: 190 },
        }));
        return;
      }

      res.writeHead(404);
      res.end('not found');
    });
  });

  await new Promise((resolve) => mockServer.listen(0, '127.0.0.1', resolve));
  const mockPort = mockServer.address().port;
  const mockUrl = `http://127.0.0.1:${mockPort}`;

  const temperProc = spawn(TEMPER_BIN, [
    'serve',
    '--node', 'e2e-node',
    '--port', String(temperPort),
    '--data', path.join(tmpDir, 'sql'),
  ], { stdio: ['ignore', 'pipe', 'pipe'] });

  let temperStderr = '';
  temperProc.stderr.on('data', (d) => { temperStderr += d.toString(); });

  try {
    await waitForHealth(temperUrl);
    console.log(`[e2e] temper-blood live at ${temperUrl}, mock services at ${mockUrl}`);

    const cfgPath = path.join(tmpDir, 'harness.json');
    fs.writeFileSync(cfgPath, JSON.stringify({
      temper_url: temperUrl,
      temper_app: 'agent_harness',
      automaton_path: 'fixtures/agent_harness.blood',
      llm_url: `${mockUrl}/v1/chat/completions`,
      llm_model: 'mock-reasoner',
      poll_interval_ms: 200,
      max_steps_per_event: 5,
      compaction_threshold: 3,
      agent_id: 'ops-e2e',
      telemetry: {
        sql_url: mockUrl,
        sql_database: 'default',
      },
      custom_tools: [
        { name: 'inspect_service', tier: 'read', method: 'GET', url: `${mockUrl}/service/inspect`, description: 'Inspect service state' },
        { name: 'scale_service', tier: 'safe', method: 'POST', url: `${mockUrl}/service/scale`, description: 'Scale service replicas' },
        { name: 'rollback_release', tier: 'destructive', method: 'POST', url: `${mockUrl}/service/rollback`, description: 'Rollback production release' },
      ],
    }, null, 2));

    // Scenario 1: Deploy automaton, start persistent GoalLoop, attach permanent HTTP & SQL watches
    await runHarness(['deploy', '--config', cfgPath]);
    await runHarness([
      'goal', 'start', '--config', cfgPath,
      '--id', 'checkout-ops',
      '--title', 'Keep checkout service healthy',
      '--adapter', 'generic',
      '--scope', 'checkout-api',
    ]);
    await runHarness([
      'watch', 'add', '--config', cfgPath,
      '--goal', 'checkout-ops',
      '--id', 'w-latency',
      '--title', 'Latency > 500ms',
      '--kind', 'http',
      '--spec', JSON.stringify({ url: `${mockUrl}/watch/latency`, field: 'alert' }),
      '--lifecycle', 'Forever',
    ]);
    await runHarness([
      'watch', 'add', '--config', cfgPath,
      '--goal', 'checkout-ops',
      '--id', 'w-errors',
      '--title', 'Application error SQL watch',
      '--kind', 'sql',
      '--spec', "SELECT Timestamp, service, Body FROM otel_logs WHERE SeverityText = 'ERROR' LIMIT 5",
      '--lifecycle', 'Forever',
    ]);
    console.log('[e2e] Scenario 1 PASS: deployed automaton, started GoalLoop, attached HTTP + SQL watches');

    // Scenario 2 + 4a: Latency spike -> inspect (leaks secrets -> scrubbed + quarantined!) -> safe scale -> spawn ephemeral Until watch
    const tick1 = JSON.parse(await runHarness(['tick', '--config', cfgPath]));
    assert(tick1.events_emitted === 1 && tick1.events_handled === 1, `unexpected tick1: ${JSON.stringify(tick1)}`);
    assert(tick1.actions_executed === 2, `expected inspect+scale = 2 actions, got ${JSON.stringify(tick1)}`);
    assert(tick1.secrets_quarantined === 1, `expected 1 secret quarantine, got ${JSON.stringify(tick1)}`);
    assert(toolCalls.some((c) => c.path === '/service/scale' && c.body.includes('"replicas":4')), 'expected scale_service call');

    let status = JSON.parse(await runHarness(['status', '--config', cfgPath]));
    let verifyWatch = status.watches.rows.find((r) => r.id === 'verify-latency');
    assert(verifyWatch && verifyWatch.fields.status === 'Active', `expected verify-latency Active, got ${JSON.stringify(verifyWatch)}`);
    assert(status.goals.rows[0].fields.active_watches === 3, `expected 3 active watches, got ${status.goals.rows[0].fields.active_watches}`);
    assert(status.goals.rows[0].fields.security_alerts === 1, `expected 1 security alert, got ${status.goals.rows[0].fields.security_alerts}`);
    const statusStr = JSON.stringify(status);
    assert(!statusStr.includes('leaked-service-secret-99') && !statusStr.includes('leaked-client-secret-77'), 'plaintext secrets must NEVER persist in Temper state');
    console.log('[e2e] Scenario 2a + 4a PASS: scaled service, spawned Until watch, scrubbed & quarantined leaked credentials');

    // Scenario 2b: Recovery -> ephemeral Until watch fires AND auto-retires!
    phase = 'recovered';
    const tick2 = JSON.parse(await runHarness(['tick', '--config', cfgPath]));
    assert(tick2.events_emitted === 1, `expected recovery watch firing, got ${JSON.stringify(tick2)}`);
    status = JSON.parse(await runHarness(['status', '--config', cfgPath]));
    verifyWatch = status.watches.rows.find((r) => r.id === 'verify-latency');
    assert(verifyWatch.fields.status === 'Retired', `expected verify-latency Retired, got ${verifyWatch.fields.status}`);
    assert(status.goals.rows[0].fields.active_watches === 2, `expected active_watches back to 2, got ${status.goals.rows[0].fields.active_watches}`);
    console.log('[e2e] Scenario 2b PASS: ephemeral Until watch auto-retired upon recovery');

    // Scenario 3: SQL error watch -> app bug diagnosis, zero infra mutations, triggers automatic memory compaction!
    phase = 'app_error';
    const callsBefore = toolCalls.length;
    const tick3 = JSON.parse(await runHarness(['tick', '--config', cfgPath]));
    assert(tick3.events_handled === 1, `expected app_error handled, got ${JSON.stringify(tick3)}`);
    assert(toolCalls.length === callsBefore, 'expected ZERO infra mutations during app validation bug');
    assert(tick3.compactions_run === 1, `expected automatic memory compaction at threshold=3, got ${JSON.stringify(tick3)}`);
    status = JSON.parse(await runHarness(['status', '--config', cfgPath]));
    assert(status.goals.rows[0].fields.compaction_gen === 1, `expected compaction_gen === 1, got ${status.goals.rows[0].fields.compaction_gen}`);
    assert(status.goals.rows[0].fields.memory_entries === 1, `expected memory_entries === 1 after compaction, got ${status.goals.rows[0].fields.memory_entries}`);
    console.log('[e2e] Scenario 3 PASS: app bug diagnosed via SQL watch with zero infra mutations + automatic memory compaction');

    // Scenario 4b + 4c: S0 kernel mathematically refuses cross-goal Watch.retire and contains_secret=true write_clean
    await runHarness(['goal', 'start', '--config', cfgPath, '--id', 'other-goal', '--title', 'Second goal', '--adapter', 'generic']);
    const crossRetireRes = await fetch(`${temperUrl}/automatons/agent_harness/Watch/w-latency/retire`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Caller-Person': 'system',
        'X-Caller-Role': 'operator',
        'X-Caller-Agent': 'ops-e2e-reasoner',
        'X-Caller-Agent-Kind': 'reasoner',
      },
      body: JSON.stringify({ goal: 'other-goal', reason: 'cross-goal tamper attempt' }),
    });
    assert(!crossRetireRes.ok, `expected S0 kernel to refuse cross-goal Watch.retire, got HTTP ${crossRetireRes.status}`);

    const badMemRes = await fetch(`${temperUrl}/automatons/agent_harness/MemoryEntry/bad-sec/write_clean`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Caller-Person': 'system',
        'X-Caller-Role': 'operator',
        'X-Caller-Agent': 'ops-e2e-reasoner',
        'X-Caller-Agent-Kind': 'reasoner',
      },
      body: JSON.stringify({
        goal: 'checkout-ops',
        kind: 'finding',
        content: 'oops secret',
        redaction_checked: true,
        contains_secret: true,
      }),
    });
    assert(!badMemRes.ok, `expected S0 kernel to refuse contains_secret=true write_clean, got HTTP ${badMemRes.status}`);
    console.log(`[e2e] Scenario 4b PASS: S0 kernel refused cross-goal tamper and unredacted secret persistence (HTTP ${badMemRes.status})`);

    // Scenario 5: Destructive rollback_release -> AwaitingApproval -> agent self-approval FORBIDDEN (403) -> person approves -> executes!
    phase = 'rollback_trigger';
    const tick4 = JSON.parse(await runHarness(['tick', '--config', cfgPath]));
    assert(tick4.approvals_requested === 1, `expected 1 destructive approval requested, got ${JSON.stringify(tick4)}`);
    assert(!toolCalls.some((c) => c.path === '/service/rollback'), 'rollback must NOT execute before human approval');

    status = JSON.parse(await runHarness(['status', '--config', cfgPath]));
    const rbAct = status.actions.rows.find((r) => r.fields.tool_name === 'rollback_release');
    assert(rbAct && rbAct.fields.status === 'AwaitingApproval', `expected AwaitingApproval, got ${JSON.stringify(rbAct)}`);

    const selfApproveRes = await fetch(`${temperUrl}/automatons/agent_harness/ToolAction/${rbAct.id}/approve`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Caller-Person': 'system',
        'X-Caller-Role': 'operator',
        'X-Caller-Agent': 'ops-e2e-reasoner',
        'X-Caller-Agent-Kind': 'reasoner',
      },
      body: JSON.stringify({ note: 'agent trying to self-approve' }),
    });
    assert(selfApproveRes.status === 403, `expected Cedar 403 on agent self-approval, got HTTP ${selfApproveRes.status}`);

    phase = 'quiet';
    await runHarness(['approve', '--config', cfgPath, '--action', rbAct.id, '--person', 'operator', '--note', 'Verified v2.4.1 rollback target']);
    const tick5 = JSON.parse(await runHarness(['tick', '--config', cfgPath]));
    assert(tick5.actions_executed === 1, `expected approved rollback executed on next tick, got ${JSON.stringify(tick5)}`);
    assert(toolCalls.some((c) => c.path === '/service/rollback' && c.body.includes('"v2.4.1"')), 'expected rollback_release executed after human approval');

    status = JSON.parse(await runHarness(['status', '--config', cfgPath]));
    const doneRb = status.actions.rows.find((r) => r.id === rbAct.id);
    assert(doneRb.fields.status === 'Succeeded' && doneRb.fields.approved_by_person === true, `expected Succeeded + approved_by_person, got ${JSON.stringify(doneRb)}`);
    console.log('[e2e] Scenario 5 PASS: destructive rollback blocked agent self-approval (403) and executed cleanly after human approval');

    console.log(`\nALL 5 END-TO-END SCENARIOS PASSED! (LLM turns=${llmTurn}, tool calls=${toolCalls.length})`);
  } finally {
    temperProc.kill('SIGTERM');
    mockServer.close();
    fs.rmSync(tmpDir, { recursive: true, force: true });
    if (temperStderr && process.env.DEBUG_E2E) {
      console.error(temperStderr);
    }
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
