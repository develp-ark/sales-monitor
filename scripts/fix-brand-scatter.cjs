/**
 * 흩어진 브랜드 되돌리기 — 그 SKU 가 제일 많이 쓰던 브랜드로.
 *
 * 왜 생기나: 파일 이름에 브랜드(아리코·윰·건우)가 없으면 upload.js 가 CSV 의
 * 「브랜드」 칸을 그대로 쓴다. 그 칸은 **쿠팡에 등록된 상품 브랜드**
 * (둔파이·후펫·EUMES·브랜드없음…)라 우리 허브 이름이 아니다.
 * 2026-12-07 에 윰 파일 하나가 그렇게 올라와 윰 SKU 377 종이 8 개로 흩어졌다.
 *
 * 들어오는 길은 upload.js 의 keepHistoryBrand 가 막았다. 이 스크립트는 **이미 흩어진 줄**을 되돌린다.
 *
 *   미리보기   node --env-file=.env.local scripts/fix-brand-scatter.cjs
 *   되돌리기   node --env-file=.env.local scripts/fix-brand-scatter.cjs --apply
 *
 * --apply 는 손대기 전에 그 줄들을 통째로 scripts/_backup-brand-scatter-<때>.json 에 적어 둔다.
 */
const fs = require('fs');
const path = require('path');
const { getDb } = require('../lib/db');
const { rebuildAll } = require('../lib/agg');

/** 우리가 쓰는 허브 이름. 이 밖의 브랜드는 쿠팡 상품 브랜드가 새어 들어온 것이다. */
const HUB_BRANDS = ['아리코', '윰', '건우코리아'];

const APPLY = process.argv.includes('--apply');

(async () => {
  const db = getDb();
  const marks = HUB_BRANDS.map(() => '?').join(',');

  const stray = await db.execute({
    sql: `SELECT id, date, brand, sku_id, sku_name, sales, stock, status, oos_flag, revenue
            FROM sales WHERE brand NOT IN (${marks}) ORDER BY date, brand, sku_id`,
    args: HUB_BRANDS,
  });

  if (!stray.rows.length) {
    console.log('흩어진 줄이 없습니다.');
    return;
  }

  // 각 SKU 가 제일 많이 쓰던 허브 브랜드
  const ids = [...new Set(stray.rows.map((r) => String(r.sku_id)))];
  const hist = new Map();
  for (let i = 0; i < ids.length; i += 900) {
    const chunk = ids.slice(i, i + 900);
    const q = await db.execute({
      sql: `SELECT sku_id, brand, COUNT(*) AS n FROM sales
             WHERE sku_id IN (${chunk.map(() => '?').join(',')}) AND brand IN (${marks})
             GROUP BY sku_id, brand`,
      args: [...chunk, ...HUB_BRANDS],
    });
    for (const row of q.rows) {
      const k = String(row.sku_id);
      const n = Number(row.n) || 0;
      const cur = hist.get(k);
      if (!cur || n > cur.n) hist.set(k, { brand: row.brand, n });
    }
  }

  const plan = [];
  const orphans = [];
  for (const r of stray.rows) {
    const h = hist.get(String(r.sku_id));
    if (h && h.brand) plan.push({ row: r, to: h.brand });
    else orphans.push(r);
  }

  const tally = {};
  for (const p of plan) {
    const k = `${p.row.brand} → ${p.to}`;
    tally[k] = tally[k] || { n: 0, sales: 0 };
    tally[k].n += 1;
    tally[k].sales += Number(p.row.sales) || 0;
  }

  console.log(`## 흩어진 줄 ${stray.rows.length}행 (${stray.rows[0].date} ~ ${stray.rows[stray.rows.length - 1].date})`);
  console.log('## 되돌릴 곳');
  for (const [k, v] of Object.entries(tally).sort((a, b) => b[1].n - a[1].n)) {
    console.log(`   ${k.padEnd(24)} ${String(v.n).padStart(5)}행 · 판매 ${v.sales}`);
  }
  if (orphans.length) {
    console.log(`\n## 과거 브랜드를 못 찾아 그냥 두는 줄 ${orphans.length}행 — 사람이 봐야 합니다`);
    for (const r of orphans.slice(0, 20)) console.log(`   ${r.date} ${r.sku_id} [${r.brand}] 판매${r.sales} ${r.sku_name}`);
  }

  if (!APPLY) {
    console.log(`\n미리보기입니다. 되돌리려면 --apply 를 붙이세요 (${plan.length}행).`);
    return;
  }

  const stamp = new Date().toISOString().replace(/[:.]/g, '-');
  const backup = path.join(__dirname, `_backup-brand-scatter-${stamp}.json`);
  fs.writeFileSync(backup, JSON.stringify(stray.rows, null, 2), 'utf8');
  console.log(`\n백업: ${backup} (${stray.rows.length}행)`);

  let done = 0;
  for (let i = 0; i < plan.length; i += 200) {
    const batch = plan.slice(i, i + 200).map((p) => ({
      sql: 'UPDATE sales SET brand = ? WHERE id = ?',
      args: [p.to, p.row.id],
    }));
    await db.batch(batch);
    done += batch.length;
  }
  console.log(`되돌림: ${done}행`);

  const left = await db.execute({
    sql: `SELECT COUNT(*) AS n FROM sales WHERE brand NOT IN (${marks})`,
    args: HUB_BRANDS,
  });
  console.log(`남은 낯선 브랜드 줄: ${left.rows[0].n}행`);

  // 집계표(agg_*)는 sales 를 보고 미리 세어 둔 값이라, brand 를 고치면 같이 안 바뀐다.
  // 흩어진 브랜드가 집계표에 0 짜리 껍데기로 남으면 대시보드 브랜드 목록에 그대로 뜬다 — 통째로 다시 센다.
  console.log('집계표 다시 세는 중…');
  await rebuildAll(db);
  const agg = await db.execute({
    sql: `SELECT brand, date, sales FROM agg_brand_daily WHERE date = ? ORDER BY brand`,
    args: [stray.rows[stray.rows.length - 1].date],
  });
  console.log('집계표 확인:');
  for (const r of agg.rows) console.log(`   ${r.date} ${String(r.brand).padEnd(10)} ${r.sales}`);
  console.log('\n★ 구글시트는 따로입니다 — 대시보드에서 윰 시트와 트렌드를 다시 동기화하고,');
  console.log('   빈 껍데기로 남은 탭(둔파이·브랜드없음·EUMES·N_A·handinhand·비체홀릭·화츠·후펫)은 손으로 지우세요.');
})().catch((e) => {
  console.error(e);
  process.exit(1);
});
