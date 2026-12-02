import { record, id, text, integer, canonical, digest, fail, selectPage, sign, matches } from '../contract.js';
import { missing } from '../persistence/database.js';
import * as plots from './plots.js';
import * as schedule from './schedule.js';
import { CHANNELS } from './schedule.js';

export const MAX_PARTS = 8;

export function adjustmentRow(db, code) {
  return missing(db.prepare('SELECT * FROM partition_adjustments WHERE code=?').get(id(code)), '没有对应分区调整');
}

export function partsOf(db, adjustment) {
  return db.prepare(`
    SELECT p.plot,p.label,p.position,pl.label AS plot_label,pl.opened,pl.closed
    FROM partition_parts p JOIN plots pl ON pl.code=p.plot
    WHERE p.adjustment=? ORDER BY p.position
  `).all(adjustment);
}

function adjustmentDescriptor(row, parts) {
  return { code: row.code, plot: row.plot, effective: row.effective, label: row.label,
    reason: row.reason, created: row.created, status: row.status,
    parts: parts.map(one => ({ plot: one.plot, label: one.label })) };
}

function parseParts(db, rawParts, oldPlot) {
  if (!Array.isArray(rawParts) || !rawParts.length || rawParts.length > MAX_PARTS) {
    fail('shape', '分区数量须为 1 至 ' + MAX_PARTS);
  }
  const seen = new Set();
  return rawParts.map((entry, position) => {
    record(entry, ['plot', 'label']);
    const plot = plots.lookup(db, entry.plot).code;
    const label = text(entry.label, '分区标签', 160);
    if (plot === oldPlot) fail('value', '新分区不能与原观测区相同');
    if (seen.has(plot)) fail('value', '分区列表出现重复');
    if (db.prepare('SELECT 1 FROM partition_parts WHERE plot=?').get(plot)) {
      fail('exists', '该分区已经属于另一次调整');
    }
    seen.add(plot);
    return { plot, label, position };
  });
}

// 登记一次可审核的分区调整：只记录“原区 → 新生效分区”的界线，绝不改写既有采集端/时段所属区。
export function adjust(db, at, raw, journal) {
  record(raw, ['adjustment', 'plot', 'effective', 'label', 'reason', 'parts']);
  const code = id(raw.adjustment, '调整编号');
  if (db.prepare('SELECT 1 FROM partition_adjustments WHERE code=?').get(code)) fail('exists', '分区调整已登记');
  const oldPlot = plots.lookup(db, raw.plot);
  const effective = integer(raw.effective, '生效点', oldPlot.opened);
  const label = text(raw.label, '调整标签');
  const reason = text(raw.reason, '调整依据', 500);
  const parts = parseParts(db, raw.parts, oldPlot.code);
  db.prepare('INSERT INTO partition_adjustments VALUES (?,?,?,?,?,?,?)')
    .run(code, oldPlot.code, effective, label, reason, at, 'active');
  const insertPart = db.prepare('INSERT INTO partition_parts(adjustment,plot,label,position) VALUES (?,?,?,?)');
  for (const part of parts) insertPart.run(code, part.plot, part.label, part.position);
  const info = { plot: oldPlot.code, effective, label, reason,
    parts: parts.map(one => ({ plot: one.plot, label: one.label })) };
  journal.append(db, at, 'partition-adjusted', code, info);
  return { adjustment: code, created: at, ...info };
}

// 可信范围说明：把调整前已批准、跨越生效点的旧时段中，生效后才观测的具体已确认帧
// 明确归属到本次调整登记的某个新分区。说明绑定帧摘要与签章事实，不可改写。
export function claimScope(db, at, raw, journal) {
  record(raw, ['claim', 'adjustment', 'assignment', 'seq', 'plot', 'note']);
  const code = id(raw.claim, '范围说明编号');
  if (db.prepare('SELECT 1 FROM scope_claims WHERE code=?').get(code)) fail('exists', '范围说明已登记');
  const adj = adjustmentRow(db, raw.adjustment);
  const parts = partsOf(db, adj.code);
  const target = id(raw.plot, '归属分区');
  if (!parts.some(one => one.plot === target)) fail('scope', '归属分区不在本次调整登记范围内');
  const assignment = schedule.lookup(db, raw.assignment);
  if (assignment.plot !== adj.plot) fail('scope', '只能为原观测区的跨越时段补充范围说明');
  const seq = integer(raw.seq, '帧序号', 1, assignment.expected);
  const packet = db.prepare('SELECT * FROM packets WHERE assignment=? AND seq=?').get(assignment.code, seq);
  if (!packet) fail('unknown', '该帧尚未到达中心，无法补充范围说明');
  if (packet.state !== 'accepted') fail('state', '帧尚未连续确认，不能进入归属统计');
  let parsed;
  try {
    parsed = JSON.parse(packet.envelope);
  } catch {
    fail('integrity', '帧信封不可读');
  }
  if (digest(parsed) !== packet.checksum) fail('integrity', '帧摘要与信封不符');
  const value = parsed.value;
  if (value.stamp < adj.effective) {
    fail('boundary', '生效点之前的观测按当时正式界线归属原区，无需也不能改挂新分区');
  }
  if (db.prepare('SELECT 1 FROM scope_claims WHERE assignment=? AND seq=?').get(assignment.code, seq)) {
    fail('exists', '该帧已有不可变的范围说明');
  }
  const note = text(raw.note, '范围说明', 500);
  const readings = Array.isArray(value.readings) ? value.readings.length : 0;
  db.prepare(`INSERT INTO scope_claims
    (code,adjustment,assignment,seq,plot,checksum,stamp,readings,note,created)
    VALUES (?,?,?,?,?,?,?,?,?,?)`).run(code, adj.code, assignment.code, seq, target,
    packet.checksum, value.stamp, readings, note, at);
  journal.append(db, at, 'scope-claimed', code, {
    claim: code, adjustment: adj.code, assignment: assignment.code, seq, plot: target,
    checksum: packet.checksum, stamp: value.stamp, readings, note,
  });
  return { claim: code, adjustment: adj.code, assignment: assignment.code, seq, plot: target,
    checksum: packet.checksum, stamp: value.stamp, created: at };
}

function assignmentBasis(db, code) {
  const lane = db.prepare('SELECT status FROM lanes WHERE assignment=?').get(code);
  const conflicts = db.prepare(`
    SELECT reason FROM anomalies WHERE assignment=?
      AND reason IN ('different-packet','broken-chain','time-order')
  `).all(code);
  // 已连续确认的帧自身具备完整签章与链依据；时段是否封闭只影响后续接收，
  // 其缺口由在途/缺失章节披露。只有合法签章下的链冲突会污染归属依据。
  const reasons = [];
  if (conflicts.length) reasons.push('chain-conflict');
  if (lane?.status === 'blocked') reasons.push('lane-blocked');
  return { laneStatus: lane?.status ?? null, reasons };
}

function acceptedFrames(db, assignment) {
  const packets = db.prepare("SELECT * FROM packets WHERE assignment=? AND state='accepted' ORDER BY seq")
    .all(assignment.code);
  const readings = db.prepare('SELECT channel,stamp,amount,quality FROM observations WHERE assignment=? AND seq=? ORDER BY channel');
  return packets.map(packet => {
    const value = JSON.parse(packet.envelope).value;
    return { assignment: assignment.code, source: assignment.source, epoch: assignment.epoch,
      plot: assignment.plot, seq: packet.seq, checksum: packet.checksum, stamp: value.stamp,
      readings: readings.all(assignment.code, packet.seq) };
  });
}

function channelStats(channel, frames) {
  const rows = frames.flatMap(frame => frame.readings.filter(one => one.channel === channel));
  const valid = rows.filter(one => one.quality === 'ok');
  let value = null;
  if (valid.length) {
    const amounts = valid.map(one => one.amount);
    value = { count: valid.length, sum: amounts.reduce((a, b) => a + b, 0),
      min: Math.min(...amounts), max: Math.max(...amounts) };
  }
  return { channel, accepted: rows.length, valid: valid.length, uncertain: rows.length - valid.length, value };
}

function zoneView(zone) {
  const frames = zone.frames;
  const clean = zone.basisReasons.length === 0;
  const channels = CHANNELS.map(channel => {
    const stats = channelStats(channel, frames);
    if (!clean) stats.value = null;
    stats.reasons = clean ? [] : zone.basisReasons;
    return stats;
  });
  return { role: zone.role, plot: zone.plot, label: zone.label, basis: zone.basis,
    basisReasons: zone.basisReasons, frameCount: frames.length,
    observationCount: frames.reduce((n, frame) => n + frame.readings.length, 0),
    usableCount: frames.reduce((n, frame) => n + frame.readings.filter(r => r.quality === 'ok').length, 0),
    channels, frames: frames.map(frame => ({
      assignment: frame.assignment, source: frame.source, epoch: frame.epoch, seq: frame.seq,
      checksum: frame.checksum, stamp: frame.stamp, basis: frame.basis, claim: frame.claim ?? null,
      counted: clean && frame.counted !== false,
      readings: frame.readings.map(r => ({ channel: r.channel, amount: r.amount, quality: r.quality })),
    })) };
}

// 按生效界线与范围说明计算一次调整的完整结算截面：
// 每个 accepted 帧恰好归入 old / 某个 new part / unattributed 之一，合计可核对。
export function buildSettlement(db, adj) {
  const parts = partsOf(db, adj.code);
  const claims = db.prepare('SELECT * FROM scope_claims WHERE adjustment=?').all(adj.code);
  const claimByFrame = new Map(claims.map(c => [`${c.assignment}:${c.seq}`, c]));

  const parent = db.prepare('SELECT * FROM assignments WHERE plot=? ORDER BY code').all(adj.plot);
  const partAssignments = new Map();
  for (const part of parts) {
    partAssignments.set(part.plot, db.prepare('SELECT * FROM assignments WHERE plot=? ORDER BY code').all(part.plot));
  }

  const basisCache = new Map();
  const basisOf = code => {
    if (!basisCache.has(code)) basisCache.set(code, assignmentBasis(db, code));
    return basisCache.get(code);
  };

  const oldZone = { role: 'old', plot: adj.plot, label: plots.lookup(db, adj.plot).label,
    basis: 'effective-boundary', frames: [], basisReasons: [] };
  const zones = parts.map(part => ({ role: 'part', plot: part.plot, label: part.label,
    basis: 'registered-partition', frames: [], basisReasons: [] }));
  const zoneByPlot = new Map([[oldZone.plot, oldZone], ...zones.map(z => [z.plot, z])]);
  const unattributed = [];
  const waiting = [];
  const rejected = [];
  let acceptedFrameCount = 0;

  const collectLaneState = assignment => {
    for (const row of db.prepare("SELECT seq,checksum,received,state,reason FROM packets WHERE assignment=? ORDER BY seq")
      .all(assignment.code)) {
      if (row.state === 'waiting') waiting.push({ assignment: assignment.code, seq: row.seq,
        checksum: row.checksum, received: row.received });
      if (row.state === 'rejected') rejected.push({ assignment: assignment.code, seq: row.seq,
        checksum: row.checksum, reason: row.reason });
    }
  };

  // 原区（调整前正式登记的整个区）的时段：按观测时刻切界线。
  for (const assignment of parent) {
    collectLaneState(assignment);
    const basis = basisOf(assignment.code);
    if (basis.reasons.length) oldZone.basisReasons.push(...basis.reasons.map(r => `${assignment.code}:${r}`));
    for (const frame of acceptedFrames(db, assignment)) {
      acceptedFrameCount++;
      const frameBasis = basis.reasons.length ? false : true;
      if (frame.stamp < adj.effective) {
        oldZone.frames.push({ ...frame, basis: 'boundary-before-effective', claim: null, counted: frameBasis });
      } else {
        const claim = claimByFrame.get(`${assignment.code}:${frame.seq}`);
        if (claim && zoneByPlot.has(claim.plot) && claim.plot !== adj.plot) {
          zoneByPlot.get(claim.plot).frames.push({ ...frame, basis: 'scope-claim:' + claim.code,
            claim: claim.code, counted: frameBasis });
          const targetBasis = basisOf(assignment.code);
          if (targetBasis.reasons.length) {
            const zone = zoneByPlot.get(claim.plot);
            zone.basisReasons.push(...targetBasis.reasons.map(r => `${assignment.code}:${r}`));
          }
        } else {
          unattributed.push({ assignment: assignment.code, source: assignment.source, epoch: assignment.epoch,
            seq: frame.seq, checksum: frame.checksum, stamp: frame.stamp, reason: 'awaiting-scope',
            readings: frame.readings.map(r => ({ channel: r.channel, amount: r.amount, quality: r.quality })) });
        }
      }
    }
  }

  // 新分区自己登记的采集端与时段：生效后按新权限办理，观测直接归属该分区。
  for (const zone of zones) {
    for (const assignment of partAssignments.get(zone.plot) ?? []) {
      collectLaneState(assignment);
      const basis = basisOf(assignment.code);
      if (basis.reasons.length) zone.basisReasons.push(...basis.reasons.map(r => `${assignment.code}:${r}`));
      for (const frame of acceptedFrames(db, assignment)) {
        acceptedFrameCount++;
        zone.frames.push({ ...frame, basis: 'new-registration', claim: null, counted: basis.reasons.length === 0 });
      }
    }
    zone.basisReasons = [...new Set(zone.basisReasons)].sort();
  }
  oldZone.basisReasons = [...new Set(oldZone.basisReasons)].sort();

  const zoneViews = [zoneView(oldZone), ...zones.map(zoneView)];
  const pendingObservationCount = unattributed.reduce((n, f) => n + f.readings.length, 0);
  const classifiedFrames = zoneViews.reduce((n, z) => n + z.frameCount, 0) + unattributed.length;
  const attributedFrames = zoneViews.reduce((n, z) => n + z.frameCount, 0);
  const acceptedObservations = zoneViews.reduce((n, z) => n + z.observationCount, 0)
    + pendingObservationCount;
  const attributedObservations = zoneViews.reduce((n, z) => n + z.observationCount, 0);
  const basisComplete = zoneViews.every(z => z.basisReasons.length === 0);

  return {
    format: 1,
    kind: 'partition-settlement',
    adjustment: adjustmentDescriptor(adj, parts),
    effective: adj.effective,
    zones: zoneViews,
    unattributed: {
      frameCount: unattributed.length,
      observationCount: pendingObservationCount,
      frames: unattributed,
    },
    inTransit: { waiting, rejected },
    reconciliation: {
      acceptedFrames: acceptedFrameCount,
      attributedFrames,
      pendingFrames: unattributed.length,
      classifiedFrames,
      acceptedObservations,
      attributedObservations,
      pendingObservations: pendingObservationCount,
      waitingPackets: waiting.length,
      rejectedPackets: rejected.length,
      tied: classifiedFrames === acceptedFrameCount &&
        attributedObservations + pendingObservationCount === acceptedObservations,
    },
    state: basisComplete ? 'settled' : 'basis-issue',
  };
}

export function preview(db, raw) {
  record(raw, ['adjustment']);
  const adj = adjustmentRow(db, raw.adjustment);
  const summary = buildSettlement(db, adj);
  return { summary, checksum: digest(summary) };
}

function descriptor(row) {
  return { number: row.number, adjustment: row.adjustment, revision: row.revision,
    checksum: row.checksum, created: row.created, status: row.status, prior: row.prior };
}

function latestSettlement(db, code) {
  return db.prepare('SELECT * FROM settlements WHERE adjustment=? ORDER BY revision DESC LIMIT 1').get(code);
}

export function publish(db, at, raw, journal) {
  record(raw, ['adjustment', 'expectChecksum'], ['prior']);
  const adj = adjustmentRow(db, raw.adjustment);
  const summary = buildSettlement(db, adj);
  const checksum = digest(summary);
  if (checksum !== raw.expectChecksum) fail('stale', '归属或证据已变化，请重新预览结算');
  const before = latestSettlement(db, adj.code);
  const intended = raw.prior === undefined ? null : integer(raw.prior, '上一份结算号', 1);
  if ((before?.number ?? null) !== intended) fail('revision', '必须从最新已发布结算承接');
  if (before && before.checksum === checksum) return descriptor(before);
  if (!summary.reconciliation.tied) fail('integrity', '归属合计与已接收帧不符');
  if (summary.state !== 'settled') fail('coverage', '存在依据不完整的归属观测，不能发布结算');
  const revision = (before?.revision ?? 0) + 1;
  if (before?.status === 'published') {
    db.prepare("UPDATE settlements SET status='superseded' WHERE number=?").run(before.number);
  }
  const inserted = db.prepare(`
    INSERT INTO settlements(adjustment,revision,summary,checksum,created,status,prior)
      VALUES (?,?,?,?,?,'published',?)
  `).run(adj.code, revision, canonical(summary), checksum, at, intended);
  const number = Number(inserted.lastInsertRowid);
  journal.append(db, at, 'settlement-published', String(number),
    { adjustment: adj.code, revision, checksum, prior: intended, state: summary.state,
      reconciliation: summary.reconciliation });
  return descriptor(missing(db.prepare('SELECT * FROM settlements WHERE number=?').get(number)));
}

export function listSettlements(db, raw) {
  record(raw, [], ['adjustment', 'after', 'limit']);
  const after = integer(raw.after ?? 0, '起点', 0);
  const limit = integer(raw.limit ?? 25, '页长', 1, 100);
  const filter = raw.adjustment === undefined ? null : id(raw.adjustment, '调整编号');
  const rows = db.prepare(`
    SELECT * FROM settlements WHERE number>? AND (? IS NULL OR adjustment=?) ORDER BY number LIMIT ?
  `).all(after, filter, filter, limit + 1);
  return selectPage(rows.map(descriptor), limit, 'number');
}

export function viewSettlement(db, raw) {
  record(raw, ['settlement']);
  const row = missing(db.prepare('SELECT * FROM settlements WHERE number=?')
    .get(integer(raw.settlement, '结算号', 1)));
  return { ...descriptor(row), summary: JSON.parse(row.summary) };
}

export function list(db, raw) {
  record(raw, [], ['after', 'limit']);
  const after = raw.after === undefined ? '' : id(raw.after, '调整编号');
  const limit = integer(raw.limit ?? 25, '页长', 1, 100);
  const rows = db.prepare(`
    SELECT a.*, (SELECT count(*) FROM partition_parts p WHERE p.adjustment=a.code) AS part_count,
      (SELECT max(revision) FROM settlements s WHERE s.adjustment=a.code) AS latest_revision
    FROM partition_adjustments a WHERE a.code>? ORDER BY a.code LIMIT ?
  `).all(after, limit + 1);
  return selectPage(rows.map(row => ({ ...adjustmentDescriptor(row, partsOf(db, row.code)),
    partCount: row.part_count, latestRevision: row.latest_revision ?? 0 })), limit, 'code');
}

function periodView(db, adj, plotCode, role) {
  const rows = db.prepare('SELECT * FROM assignments WHERE plot=? ORDER BY starts,code').all(plotCode);
  return rows.map(a => {
    const lane = db.prepare('SELECT high,head,status FROM lanes WHERE assignment=?').get(a.code);
    const counts = db.prepare(`
      SELECT count(*) AS stored,
        sum(CASE WHEN state='accepted' THEN 1 ELSE 0 END) AS accepted,
        sum(CASE WHEN state='waiting' THEN 1 ELSE 0 END) AS waiting,
        sum(CASE WHEN state='rejected' THEN 1 ELSE 0 END) AS rejected
      FROM packets WHERE assignment=?
    `).get(a.code);
    const obs = db.prepare(`
      SELECT count(*) AS total, sum(CASE WHEN quality='ok' THEN 1 ELSE 0 END) AS usable,
        sum(CASE WHEN stamp<? THEN 1 ELSE 0 END) AS before_side,
        sum(CASE WHEN stamp>=? THEN 1 ELSE 0 END) AS after_side
      FROM observations WHERE assignment=?
    `).get(adj.effective, adj.effective, a.code);
    let relation = 'new-zone';
    if (role === 'old') {
      if (a.ends <= adj.effective) relation = 'before';
      else if (a.starts >= adj.effective) relation = 'after';
      else relation = 'crossing';
    }
    return { assignment: a.code, source: a.source, epoch: a.epoch, plot: a.plot, role,
      starts: a.starts, ends: a.ends, expected: a.expected, canceled: a.canceled,
      relation, lane: { high: lane?.high ?? 0, head: lane?.head ?? null, status: lane?.status ?? null },
      packets: { stored: counts.stored ?? 0, accepted: counts.accepted ?? 0,
        waiting: counts.waiting ?? 0, rejected: counts.rejected ?? 0 },
      observations: { total: obs.total ?? 0, usable: obs.usable ?? 0,
        beforeEffective: obs.before_side ?? 0, afterEffective: obs.after_side ?? 0 } };
  });
}

// 管理端：一次调整前后的时段、已接收记录、在途帧与归属待核的完整变化截面。
export function view(db, raw) {
  record(raw, ['adjustment']);
  const adj = adjustmentRow(db, raw.adjustment);
  const parts = partsOf(db, adj.code);
  const at = db.prepare("SELECT value FROM settings WHERE name='clock'").get().value;
  const periods = [
    ...periodView(db, adj, adj.plot, 'old'),
    ...parts.flatMap(part => periodView(db, adj, part.plot, 'part').map(row => ({ ...row, part: part.plot }))),
  ];
  const claims = db.prepare('SELECT * FROM scope_claims WHERE adjustment=? ORDER BY created,code').all(adj.code)
    .map(row => ({ ...row }));
  const settlements = db.prepare(`
    SELECT number,revision,status,created,checksum,prior FROM settlements
    WHERE adjustment=? ORDER BY number
  `).all(adj.code);
  const summary = buildSettlement(db, adj);
  return { at, adjustment: adjustmentDescriptor(adj, parts), periods, claims, settlements,
    received: {
      acceptedFrames: summary.reconciliation.acceptedFrames,
      waitingPackets: summary.reconciliation.waitingPackets,
      rejectedPackets: summary.reconciliation.rejectedPackets,
      acceptedObservations: summary.reconciliation.acceptedObservations,
    },
    attribution: {
      old: summary.zones.find(z => z.role === 'old')?.frameCount ?? 0,
      parts: summary.zones.filter(z => z.role === 'part').reduce((n, z) => n + z.frameCount, 0),
      pending: summary.unattributed.frameCount,
      pendingObservations: summary.unattributed.observationCount,
    },
    inTransit: summary.inTransit.waiting,
    pendingAttribution: summary.unattributed.frames,
    settlement: summary,
  };
}

export function issueProof(db, raw, journal) {
  record(raw, ['settlement']);
  const row = missing(db.prepare('SELECT * FROM settlements WHERE number=?')
    .get(integer(raw.settlement, '结算号', 1)));
  const value = { format: 1, number: row.number, revision: row.revision, adjustment: row.adjustment,
    created: row.created, checksum: row.checksum };
  return { value, proof: sign(journal.secret, 'settlement', value) };
}

export function verifyProof(db, raw, journal) {
  record(raw, ['value', 'proof']);
  if (!matches(sign(journal.secret, 'settlement', raw.value), raw.proof)) {
    return { valid: false, reason: 'signature' };
  }
  const expected = issueProof(db, { settlement: raw.value.number }, journal).value;
  const row = missing(db.prepare('SELECT * FROM settlements WHERE number=?').get(raw.value.number));
  return { valid: canonical(expected) === canonical(raw.value) &&
      digest(JSON.parse(row.summary)) === row.checksum,
    status: row.status, adjustment: row.adjustment };
}
