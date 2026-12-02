import test from 'node:test';
import assert from 'node:assert/strict';
import { scenario, chain, seal, publish, network } from './support.js';
import { send } from '../src/ingest/transport.js';
import { envelope } from '../src/ingest/wire.js';
import { ZERO } from '../src/persistence/journal.js';
import { verifyBundle } from '../src/reports/bundle.js';

function code(expected) {
  return error => error.code === expected;
}

const seasonFrames = [
  { stamp: 3000005, air: 201, soil: 401 },
  { stamp: 3000015, air: 202, soil: 402 },
  { stamp: 3000035, air: 203, soil: 403 },
  { stamp: 3000045, air: 204, soil: 404 },
  { stamp: 3000055, air: 205, soil: 405 },
];
const EFFECTIVE = 3000030;

function seasonBox(f, name, source, assignment) {
  const box = f.outbox(name, source, assignment, 1);
  for (const frame of seasonFrames) {
    box.append(frame.stamp, [
      { channel: 'air-index', value: frame.air, quality: 'ok' },
      { channel: 'soil-index', value: frame.soil, quality: 'ok' },
    ]);
  }
  return box;
}

test('partition adjustment splits a crossing plan by observation time and settles clear plus claimed attribution', async t => {
  const f = scenario(t, 5);
  const { port } = await network(f, t);
  f.apply('add-plot', { plot: 'east', label: '东部分区' });
  f.apply('add-plot', { plot: 'west', label: '西部分区' });
  f.add('east-station', 'east');
  f.add('west-station', 'west');

  // 原值班计划 morning 涵盖整个 north 区，窗口 3000000..3000060，跨越拟调整生效点。
  f.at = 3000020;
  const oldBox = seasonBox(f, 'old-box', 'station', 'morning');

  // 调整登记前，前两帧已经经真实回环请求送达并取得中心签章回执。
  const firstBatch = await oldBox.transmit(port, 2);
  assert.deepEqual(firstBatch.delivered.map(one => one.seq), [1, 2]);
  assert.ok(firstBatch.delivered.every(one => one.state === 'accepted'));
  assert.deepEqual(oldBox.report().waiting, [3, 4, 5]);

  // 登记可审核的分区调整：不改写任何既有采集端或时段所属区。
  f.at = 3000031;
  const adjusted = f.apply('adjust-partition', {
    adjustment: 'split-season', plot: 'north', effective: EFFECTIVE,
    label: '季节内东西分区', reason: '合成场景：原全区采集计划按东西管理分区结算',
    parts: [{ plot: 'east', label: '东部分区' }, { plot: 'west', label: '西部分区' }],
  });
  assert.equal(adjusted.plot, 'north');
  assert.deepEqual(adjusted.parts.map(one => one.plot), ['east', 'west']);
  assert.equal(f.apply('partitions', {}).items[0].code, 'split-season');

  // 调整是叠加界线：既有采集端与时段的所属区绝不被改写，旧报表才能按原界线核查。
  const sourceRows = f.apply('sources', {}).items;
  assert.equal(sourceRows.find(one => one.code === 'station').plot, 'north');
  assert.equal(sourceRows.find(one => one.code === 'east-station').plot, 'east');
  assert.equal(f.apply('assignments', {}).items.find(one => one.code === 'morning').plot, 'north');

  // 调整后继续用原真实签章把本机待收件 3..5 补报上来，链与序号延续。
  f.at = 3000056;
  const rest = await oldBox.transmit(port);
  assert.deepEqual(rest.delivered.map(one => [one.seq, one.state, one.high]),
    [[3, 'accepted', 3], [4, 'accepted', 4], [5, 'accepted', 5]]);
  assert.deepEqual(oldBox.report().waiting, []);

  // 重复送达同一帧只返回既有确认，不重复确认同一观测。
  const repeated = await send(port, oldBox.stored()[2]);
  assert.equal(repeated.value.duplicate, true);
  assert.equal(repeated.value.state, 'accepted');
  assert.equal(repeated.value.high, 5);
  assert.deepEqual((await oldBox.transmit(port)).delivered, []);

  // 生效后新分区使用新登记分区下的新采集端、新材料与新时段。
  f.at = 3000060;
  f.assignment('east-plan', 'east-station', 1, { starts: 3000060, ends: 3000120, channels: ['air-index'] });
  assert.equal(f.apply('assignments', {}).items.find(one => one.code === 'east-plan').plot, 'east');
  const eastBox = f.outbox('east-box', 'east-station', 'east-plan', 1);
  eastBox.append(3000070, [{ channel: 'air-index', value: 700, quality: 'ok' }]);
  f.at = 3000070;
  const eastSent = await eastBox.transmit(port);
  assert.deepEqual(eastSent.delivered.map(one => one.state), ['accepted']);

  // 旧资格不能提交新分区材料：伪造身份会在路由处被拒，用旧材料伪造新身份则签章失败。
  const misrouted = envelope(f.keys.station, {
    format: 1, source: 'station', epoch: 1, assignment: 'east-plan', seq: 1, previous: ZERO,
    stamp: 3000070, readings: [{ channel: 'air-index', value: 999, quality: 'ok' }],
  });
  assert.throws(() => f.center.submit(misrouted), code('scope'));
  const forged = envelope(f.keys.station, {
    format: 1, source: 'east-station', epoch: 1, assignment: 'east-plan', seq: 1, previous: ZERO,
    stamp: 3000070, readings: [{ channel: 'air-index', value: 999, quality: 'ok' }],
  });
  assert.throws(() => f.center.submit(forged), code('authentication'));

  // 归属待核截面：生效后的旧时段帧 3/4/5 尚未有范围说明；新区自有帧已明确。
  const pendingView = f.apply('partition', { adjustment: 'split-season' });
  assert.equal(pendingView.adjustment.effective, EFFECTIVE);
  assert.deepEqual(pendingView.pendingAttribution.map(one => one.seq), [3, 4, 5]);
  assert.deepEqual(pendingView.inTransit, []);
  assert.equal(pendingView.attribution.old, 2);
  assert.equal(pendingView.attribution.parts, 1);
  assert.equal(pendingView.attribution.pending, 3);
  const morningPeriod = pendingView.periods.find(one => one.assignment === 'morning');
  assert.equal(morningPeriod.relation, 'crossing');
  assert.deepEqual([morningPeriod.observations.beforeEffective, morningPeriod.observations.afterEffective], [4, 6]);
  assert.equal(pendingView.periods.find(one => one.assignment === 'east-plan').role, 'part');

  // 补充可信范围说明：把具体已确认帧绑定到登记的新分区。
  f.at = 3000071;
  f.apply('attribute-scope', {
    claim: 'claim-east-3', adjustment: 'split-season', assignment: 'morning', seq: 3, plot: 'east',
    note: '合成标签：第3帧观测位置属于东部分区',
  });
  f.apply('attribute-scope', {
    claim: 'claim-west-4', adjustment: 'split-season', assignment: 'morning', seq: 4, plot: 'west',
    note: '合成标签：第4帧观测位置属于西部分区',
  });
  assert.throws(() => f.apply('attribute-scope', {
    claim: 'bad-before', adjustment: 'split-season', assignment: 'morning', seq: 1, plot: 'east', note: 'x',
  }), code('boundary'));
  assert.throws(() => f.apply('attribute-scope', {
    claim: 'bad-plot', adjustment: 'split-season', assignment: 'morning', seq: 3, plot: 'north', note: 'x',
  }), code('scope'));
  assert.throws(() => f.apply('attribute-scope', {
    claim: 'dup-claim', adjustment: 'split-season', assignment: 'morning', seq: 3, plot: 'east', note: 'x',
  }), code('exists'));
  assert.throws(() => f.apply('attribute-scope', {
    claim: 'bad-seq', adjustment: 'split-season', assignment: 'morning', seq: 9, plot: 'east', note: 'x',
  }), code('value'));
  assert.throws(() => f.apply('attribute-scope', {
    claim: 'bad-adjustment', adjustment: 'missing', assignment: 'morning', seq: 3, plot: 'east', note: 'x',
  }), code('unknown'));

  // 结算预览：只有归属明确且依据完整的观测进入分区合计；帧5保留为无法归属部分。
  const preview = f.apply('partition-settlement', { adjustment: 'split-season' });
  const summary = preview.summary;
  assert.equal(summary.state, 'settled');
  assert.equal(summary.reconciliation.tied, true);
  assert.deepEqual([summary.reconciliation.acceptedFrames, summary.reconciliation.attributedFrames,
    summary.reconciliation.pendingFrames], [6, 5, 1]);
  assert.deepEqual([summary.reconciliation.acceptedObservations, summary.reconciliation.attributedObservations,
    summary.reconciliation.pendingObservations], [11, 9, 2]);

  const oldZone = summary.zones.find(one => one.role === 'old');
  const eastZone = summary.zones.find(one => one.plot === 'east');
  const westZone = summary.zones.find(one => one.plot === 'west');
  assert.deepEqual(oldZone.frames.map(one => one.seq), [1, 2]);
  assert.deepEqual(oldZone.channels.map(one => [one.channel, one.value]), [
    ['air-index', { count: 2, sum: 403, min: 201, max: 202 }],
    ['soil-index', { count: 2, sum: 803, min: 401, max: 402 }],
    ['light-index', null],
  ]);
  assert.deepEqual(eastZone.frames.map(one => [one.assignment, one.seq, one.basis]), [
    ['morning', 3, 'scope-claim:claim-east-3'],
    ['east-plan', 1, 'new-registration'],
  ]);
  assert.deepEqual(eastZone.channels.map(one => [one.channel, one.value]), [
    ['air-index', { count: 2, sum: 903, min: 203, max: 700 }],
    ['soil-index', { count: 1, sum: 403, min: 403, max: 403 }],
    ['light-index', null],
  ]);
  assert.deepEqual(westZone.frames.map(one => [one.assignment, one.seq]), [['morning', 4]]);
  assert.deepEqual(westZone.channels.find(one => one.channel === 'air-index').value,
    { count: 1, sum: 204, min: 204, max: 204 });
  assert.deepEqual(summary.unattributed.frames.map(one => [one.assignment, one.seq, one.reason]),
    [['morning', 5, 'awaiting-scope']]);
  assert.deepEqual(summary.unattributed.frames[0].readings.map(one => one.amount), [205, 405]);

  // 发布结算并核对中心签章；管理视图能查到调整、说明与结算。
  const published = f.apply('publish-settlement', {
    adjustment: 'split-season', expectChecksum: preview.checksum,
  });
  assert.equal(published.revision, 1);
  const proof = f.apply('settlement-proof', { settlement: published.number });
  const verified = f.apply('verify-settlement', proof);
  assert.equal(verified.valid, true);
  assert.equal(verified.adjustment, 'split-season');
  const detail = f.apply('settlement', { settlement: published.number });
  assert.equal(detail.checksum, preview.checksum);
  const after = f.apply('partition', { adjustment: 'split-season' });
  assert.equal(after.claims.length, 2);
  assert.equal(after.settlements.length, 1);
  assert.equal(after.attribution.pending, 1);

  // 重复调整登记与越权分区登记均被拒绝。
  assert.throws(() => f.apply('adjust-partition', {
    adjustment: 'split-season', plot: 'north', effective: EFFECTIVE, label: '重复', reason: 'x',
    parts: [{ plot: 'east', label: '东部分区' }],
  }), code('exists'));
  assert.throws(() => f.apply('adjust-partition', {
    adjustment: 'split-again', plot: 'north', effective: EFFECTIVE, label: '冲突分区', reason: 'x',
    parts: [{ plot: 'east', label: '东部分区' }],
  }), code('exists'));

  // 观测与帧没有因补报/重发而重复；独立账本核查通过。
  const audit = f.apply('inspect');
  assert.equal(audit.ok, true, JSON.stringify(audit.findings));
  assert.equal(audit.counts.packets, 6);
  assert.equal(audit.counts.observations, 11);
  assert.equal(audit.counts.scope_claims, 2);
  assert.equal(audit.counts.settlements, 1);
  assert.equal(f.apply('lane', { assignment: 'morning' }).high, 5);

  // 中心重启后调整、说明与结算均可从私有账本恢复并继续核查。
  f.restart();
  const reopened = f.apply('partition-view', { adjustment: 'split-season' });
  assert.equal(reopened.claims.length, 2);
  assert.equal(reopened.settlements.length, 1);
  assert.equal(reopened.settlement.reconciliation.tied, true);
  assert.equal(f.apply('verify-settlement', f.apply('settlement-proof', {
    settlement: published.number,
  })).valid, true);
  assert.equal(f.apply('inspect').ok, true);
});

test('management change view tracks in-transit packets and boundary-side observation counts', t => {
  const f = scenario(t, 3);
  f.apply('add-plot', { plot: 'east', label: '东部分区' });
  f.at = 3000020;
  const frames = chain(f, 3);

  // 序号3先到但缺少前驱，处于在途暂存。
  f.center.submit(frames[2]);
  f.apply('adjust-partition', {
    adjustment: 'split', plot: 'north', effective: 3000030, label: '东西划分',
    reason: '在途核查', parts: [{ plot: 'east', label: '东部分区' }],
  });
  let view = f.apply('partition-changes', { adjustment: 'split' });
  assert.deepEqual(view.inTransit.map(one => [one.assignment, one.seq]), [['morning', 3]]);
  const morning = view.periods.find(one => one.assignment === 'morning');
  assert.equal(morning.relation, 'crossing');
  assert.equal(morning.packets.waiting, 1);
  assert.equal(morning.observations.total, 0);
  assert.equal(view.attribution.pending, 0);

  // 补齐前驱后链连续确认；三帧观测时刻都在生效点之前，明确归原区。
  f.center.submit(frames[0]);
  f.center.submit(frames[1]);
  view = f.apply('partition-view', { adjustment: 'split' });
  assert.deepEqual(view.inTransit, []);
  assert.deepEqual(view.pendingAttribution, []);
  assert.deepEqual(view.settlement.zones[0].frames.map(one => one.seq), [1, 2, 3]);
  assert.deepEqual(view.periods.find(one => one.assignment === 'morning').observations,
    { total: 6, usable: 6, beforeEffective: 6, afterEffective: 0 });
  assert.equal(f.apply('inspect').ok, true);
});

test('reports published before the adjustment keep verifying under the original boundary', t => {
  const f = scenario(t, 2);
  const frames = chain(f, 2);
  for (const frame of frames) f.center.submit(frame);
  seal(f);
  const report = publish(f);
  const proof = f.apply('report-proof', { report: report.number });
  assert.equal(f.apply('verify-report', proof).valid, true);
  const historical = f.apply('historical-report', { report: report.number });
  assert.equal(historical.valid, true);
  const bundle = f.apply('report-bundle', { report: report.number });
  assert.equal(verifyBundle(f.apply('receipt-key').publicKey, bundle).valid, true);

  // 调整在旧报告发布之后才登记；旧报告的原始截点复核事实不变。
  f.apply('add-plot', { plot: 'east', label: '东部分区' });
  f.at = 3000181;
  f.apply('adjust-partition', {
    adjustment: 'later-split', plot: 'north', effective: 3000040, label: '事后分区',
    reason: '旧报告继续按当时界线核查', parts: [{ plot: 'east', label: '东部分区' }],
  });
  const replayed = f.apply('historical-report', { report: report.number });
  assert.equal(replayed.valid, true);
  assert.equal(replayed.checksum, historical.checksum);
  assert.equal(f.apply('verify-report', proof).valid, true);
  const view = f.apply('partition', { adjustment: 'later-split' });
  assert.deepEqual(view.settlement.zones[0].frames.map(one => one.seq), [1, 2]);
  assert.equal(view.settlement.unattributed.frameCount, 0);
  assert.equal(f.apply('inspect').ok, true);
});

test('settlement revisions are immutable snapshots and stale checksums are rejected', t => {
  const f = scenario(t, 2);
  f.apply('add-plot', { plot: 'east', label: '东部分区' });
  f.at = 3000020;
  const frames = chain(f, 2);
  for (const frame of frames) f.center.submit(frame);
  f.apply('adjust-partition', {
    adjustment: 'split', plot: 'north', effective: 3000010, label: '生效点早于观测',
    reason: '修订核查', parts: [{ plot: 'east', label: '东部分区' }],
  });
  const first = f.apply('partition-settlement', { adjustment: 'split' });
  assert.equal(first.summary.unattributed.frameCount, 2);
  assert.throws(() => f.apply('publish-settlement', {
    adjustment: 'split', expectChecksum: '0'.repeat(64),
  }), code('stale'));

  const v1 = f.apply('publish-settlement', { adjustment: 'split', expectChecksum: first.checksum });
  assert.equal(v1.revision, 1);

  f.apply('attribute-scope', {
    claim: 'claim-1', adjustment: 'split', assignment: 'morning', seq: 1, plot: 'east', note: '帧1归东区',
  });
  const second = f.apply('partition-settlement', { adjustment: 'split' });
  assert.notEqual(second.checksum, first.checksum);
  assert.throws(() => f.apply('publish-settlement', {
    adjustment: 'split', expectChecksum: first.checksum, prior: v1.number,
  }), code('stale'));
  assert.throws(() => f.apply('publish-settlement', {
    adjustment: 'split', expectChecksum: second.checksum,
  }), code('revision'));
  const v2 = f.apply('publish-settlement', {
    adjustment: 'split', expectChecksum: second.checksum, prior: v1.number,
  });
  assert.equal(v2.revision, 2);
  assert.equal(v2.prior, v1.number);

  const oldSnapshot = f.apply('settlement', { settlement: v1.number });
  assert.equal(oldSnapshot.status, 'superseded');
  assert.equal(oldSnapshot.summary.unattributed.frameCount, 2);
  const current = f.apply('settlement', { settlement: v2.number });
  assert.equal(current.status, 'published');
  assert.equal(current.summary.unattributed.frameCount, 1);
  assert.equal(f.apply('verify-settlement', f.apply('settlement-proof', { settlement: v1.number })).valid, true);
  assert.equal(f.apply('verify-settlement', f.apply('settlement-proof', { settlement: v2.number })).valid, true);
  const list = f.apply('settlements', { adjustment: 'split' });
  assert.deepEqual(list.items.map(one => [one.number, one.revision, one.status]),
    [[v1.number, 1, 'superseded'], [v2.number, 2, 'published']]);
  assert.equal(f.apply('inspect').ok, true);
});

test('new partition completes its own assignment and publishes through the original report pipeline', t => {
  const f = scenario(t, 1);
  f.apply('add-plot', { plot: 'east', label: '东部分区' });
  f.add('east-station', 'east');
  f.at = 3000060;
  f.assignment('east-plan', 'east-station', 1, {
    starts: 3000060, ends: 3000120, channels: ['air-index'],
  });
  const box = f.outbox('east-box', 'east-station', 'east-plan', 1);
  box.append(3000070, [{ channel: 'air-index', value: 800, quality: 'ok' }]);
  f.at = 3000070;
  f.center.submit(box.stored()[0]);
  f.at = 3000240;
  f.apply('sweep', {});

  const scope = { plot: 'east', starts: 3000060, ends: 3000120 };
  const preview = f.apply('preview', scope);
  assert.equal(preview.summary.state, 'complete');
  const report = f.apply('publish-report', { ...scope, expectChecksum: preview.checksum });
  assert.equal(report.plot, 'east');
  const view = f.apply('report', { report: report.number });
  assert.equal(view.summary.metrics.find(one => one.channel === 'air-index').value.sum, 800);
  assert.equal(f.apply('inspect').ok, true);
});
