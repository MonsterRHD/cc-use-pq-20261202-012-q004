import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Fixture } from './demo.js';
import { createServer, listen, send } from './ingest/transport.js';

// 本地合成的分区调整演示：原全区计划跨越生效点，旧帧先送达、其余本机待传；
// 调整后用原签章补送、为生效后帧补充范围说明、发布分区结算并做独立核查。
export async function partitionDemo() {
  const folder = mkdtempSync(join(tmpdir(), 'fieldwatch-partition-'));
  const f = new Fixture(folder);
  const server = createServer(f.center);
  try {
    const port = await listen(server);
    f.assignment('morning', 'station', 5);
    f.apply('add-plot', { plot: 'east', label: '东部分区' });
    f.apply('add-plot', { plot: 'west', label: '西部分区' });
    f.add('east-station', 'east');
    f.add('west-station', 'west');

    const samples = [
      { stamp: 3000005, air: 201, soil: 401 },
      { stamp: 3000015, air: 202, soil: 402 },
      { stamp: 3000035, air: 203, soil: 403 },
      { stamp: 3000045, air: 204, soil: 404 },
      { stamp: 3000055, air: 205, soil: 405 },
    ];
    f.at = 3000020;
    const oldBox = f.outbox('old-box', 'station', 'morning', 1);
    for (const frame of samples) {
      oldBox.append(frame.stamp, [
        { channel: 'air-index', value: frame.air, quality: 'ok' },
        { channel: 'soil-index', value: frame.soil, quality: 'ok' },
      ]);
    }
    await oldBox.transmit(port, 2);

    f.at = 3000031;
    f.apply('adjust-partition', {
      adjustment: 'season-split', plot: 'north', effective: 3000030,
      label: '季节内东西分区', reason: '演示：按新管理分区结算跨越时段',
      parts: [{ plot: 'east', label: '东部分区' }, { plot: 'west', label: '西部分区' }],
    });

    f.at = 3000056;
    const resumed = await oldBox.transmit(port);
    if (resumed.waiting.length) throw new Error('旧待收件未能延续');
    const duplicate = await send(port, oldBox.stored()[2]);
    if (!duplicate.value.duplicate) throw new Error('重复帧未按既有确认幂等处理');

    f.at = 3000060;
    f.assignment('east-plan', 'east-station', 1, {
      starts: 3000060, ends: 3000120, channels: ['air-index'],
    });
    const eastBox = f.outbox('east-box', 'east-station', 'east-plan', 1);
    eastBox.append(3000070, [{ channel: 'air-index', value: 700, quality: 'ok' }]);
    f.at = 3000070;
    await eastBox.transmit(port);

    f.at = 3000071;
    f.apply('attribute-scope', {
      claim: 'claim-east-3', adjustment: 'season-split', assignment: 'morning', seq: 3,
      plot: 'east', note: '合成标签：第3帧属于东部分区',
    });
    f.apply('attribute-scope', {
      claim: 'claim-west-4', adjustment: 'season-split', assignment: 'morning', seq: 4,
      plot: 'west', note: '合成标签：第4帧属于西部分区',
    });

    const preview = f.apply('partition-settlement', { adjustment: 'season-split' });
    if (!preview.summary.reconciliation.tied) throw new Error('归属合计不平');
    const published = f.apply('publish-settlement', {
      adjustment: 'season-split', expectChecksum: preview.checksum,
    });
    const proof = f.apply('settlement-proof', { settlement: published.number });
    const verified = f.apply('verify-settlement', proof);
    const audit = f.apply('inspect');
    if (!verified.valid || !audit.ok) throw new Error('结算签章或账本核查失败');

    const zones = Object.fromEntries(preview.summary.zones.map(zone => [zone.plot, {
      frames: zone.frameCount,
      air: zone.channels.find(channel => channel.channel === 'air-index').value,
      soil: zone.channels.find(channel => channel.channel === 'soil-index').value,
    }]));
    return {
      adjustment: 'season-split', effective: 3000030,
      resumed: resumed.delivered.map(one => one.seq),
      duplicateHigh: duplicate.value.high,
      zones,
      unattributed: preview.summary.unattributed.frames.map(frame => frame.seq),
      reconciliation: preview.summary.reconciliation,
      settlement: published.number, revision: published.revision, verified: verified.valid,
      audit: { ok: audit.ok, counts: audit.counts },
    };
  } finally {
    await new Promise(resolve => server.close(resolve));
    f.center.close();
    rmSync(folder, { recursive: true, force: true });
  }
}
