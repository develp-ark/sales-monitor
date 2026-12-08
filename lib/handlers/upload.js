const { google } = require('googleapis');

const SPREADSHEET_ID = '1XCIdrZuHfwoPEqF6u0bVPn4fX32YCOXCKmGUMFz4dSw';

// ── 브랜드별 컬러 ──
const BRAND_COLORS = {
  '건우코리아': {
    header: { red: 0.94, green: 0.27, blue: 0.32 },
    headerText: { red: 1, green: 1, blue: 1 },
    light: { red: 1, green: 0.93, blue: 0.93 },
  },
  '아리코': {
    header: { red: 0.19, green: 0.51, blue: 0.96 },
    headerText: { red: 1, green: 1, blue: 1 },
    light: { red: 0.92, green: 0.95, blue: 1 },
  },
  '윰': {
    header: { red: 0, green: 0.71, blue: 0.58 },
    headerText: { red: 1, green: 1, blue: 1 },
    light: { red: 0.91, green: 0.98, blue: 0.96 },
  },
};
const DEFAULT_BRAND_COLOR = {
  header: { red: 0.24, green: 0.52, blue: 0.78 },
  headerText: { red: 1, green: 1, blue: 1 },
  light: { red: 0.9, green: 0.93, blue: 1 },
};

function getBrandColor(name) {
  return BRAND_COLORS[name] || DEFAULT_BRAND_COLOR;
}

/** 0-based column index → A1 letter (0→A, 25→Z, 26→AA) */
function colToA1(zeroBasedCol) {
  let n = zeroBasedCol + 1;
  let s = '';
  while (n > 0) {
    const r = (n - 1) % 26;
    s = String.fromCharCode(65 + r) + s;
    n = Math.floor((n - 1) / 26);
  }
  return s;
}

function addDaysIso(isoDate, deltaDays) {
  const x = new Date(`${isoDate}T12:00:00.000Z`);
  x.setUTCDate(x.getUTCDate() + deltaDays);
  return x.toISOString().slice(0, 10);
}

async function getSheetsAsync() {
  const raw = process.env.GOOGLE_PRIVATE_KEY || '';
  const email = process.env.GOOGLE_CLIENT_EMAIL || '';
  console.log('[SHEETS AUTH] email:', email.length, 'key:', raw.length, 'hasNewline:', raw.includes('\n'));
  let key = raw;
  if (raw.length > 0 && !raw.includes('\n') && raw.includes('\\n')) {
    key = raw.replace(/\\n/g, '\n');
  }
  console.log('[SHEETS AUTH] final key length:', key.length, 'lines:', key.split('\n').length);
  const auth = new google.auth.JWT({
    email: email,
    key: key,
    scopes: ['https://www.googleapis.com/auth/spreadsheets']
  });
  await auth.authorize();
  console.log('[SHEETS AUTH] authorize success');
  return google.sheets({ version: 'v4', auth });
}


/**
 * 브랜드 시트 동기화.
 *
 * 기존 시트를 읽어 skuMap 으로 만든 뒤 rows 를 병합하므로, 호출부는 브랜드 전체 이력이
 * 아니라 이번에 올라온 날짜의 행만 넘기면 된다 (DB 읽기 25만 -> 1천).
 * opts.fetchAll: 시트가 비어 있어 과거 이력을 복구해야 할 때만 쓰는 전체 조회 함수.
 */
async function syncBrandSheet(brandName, rows, opts) {
  const sheets = await getSheetsAsync();
  if (!sheets) return;

  const bc = getBrandColor(brandName);

  // 1) 시트 존재 확인 / 생성
  let sheetId;
  const meta = await sheets.spreadsheets.get({
    spreadsheetId: SPREADSHEET_ID,
    fields: 'sheets(properties(sheetId,title,gridProperties),conditionalFormats(booleanRule))'
  });
  const existing = meta.data.sheets.find(s => s.properties.title === brandName);
  if (existing) {
    sheetId = existing.properties.sheetId;
  } else {
    const addRes = await sheets.spreadsheets.batchUpdate({
      spreadsheetId: SPREADSHEET_ID,
      requestBody: {
        requests: [{ addSheet: { properties: { title: brandName } } }]
      }
    });
    sheetId = addRes.data.replies[0].addSheet.properties.sheetId;
  }

  // 2) 기존 데이터 읽기
  let existingRows = [];
  try {
    const res = await sheets.spreadsheets.values.get({
      spreadsheetId: SPREADSHEET_ID,
      range: `${brandName}!A1:ZZ`
    });
    existingRows = res.data.values || [];
  } catch (e) {
    console.log('[SHEETS] No existing data, starting fresh');
    if (existing) {
      console.error('[SHEETS] 기존 시트 읽기 실패:', e.message);
      return;
    }
  }

  // 3) 기존 데이터를 SKU Map으로 변환 + 제외 목록 보존
  const skuMap = {};
  const excludeMap = {};
  let existingDates = [];
  const fixedCols = 5;

  if (existingRows.length >= 2) {
    const header = existingRows[0];
    const firstColHeader = String(header[0] || '').trim();
    const hasExcludeCol = firstColHeader === '제외';
    const oldFixedCols = hasExcludeCol ? 5 : 4;
    const skuIdColIdx = hasExcludeCol ? 1 : 0;
    const skuNameColIdx = hasExcludeCol ? 2 : 1;
    const stockColIdx = hasExcludeCol ? 3 : 2;
    const statusColIdx = hasExcludeCol ? 4 : 3;

    existingDates = header.slice(oldFixedCols).map(h => String(h).trim());

    const row1First = String(existingRows[1]?.[skuIdColIdx] ?? '').trim();
    const row1IsSum = row1First === '합계' || row1First.startsWith('=');
    const dataStartIndex = row1IsSum ? 2 : 1;

    for (let r = dataStartIndex; r < existingRows.length; r++) {
      const row = existingRows[r];
      const skuId = String(row[skuIdColIdx] || '').trim();
      if (!skuId || skuId === '합계') continue;

      if (hasExcludeCol) {
        const excludeVal = String(row[0] || '').trim().toUpperCase();
        if (excludeVal === 'Y' || excludeVal === 'YES') {
          excludeMap[skuId] = 'Y';
        }
      }

      const skuName = String(row[skuNameColIdx] || '').trim();
      const stockCell = row[stockColIdx];
      const statusCell = row[statusColIdx];

      if (!skuMap[skuId]) {
        skuMap[skuId] = {
          name: skuName,
          stock: stockCell !== undefined && stockCell !== null ? stockCell : '',
          status: statusCell !== undefined && statusCell !== null ? statusCell : '',
          latestDate: '',
          dates: {}
        };
      }
      for (let d = 0; d < existingDates.length; d++) {
        const dateKey = existingDates[d];
        const val = row[oldFixedCols + d];
        if (val !== undefined && val !== null && val !== '') {
          skuMap[skuId].dates[dateKey] = Number(val) || 0;
        }
      }
      const dk = Object.keys(skuMap[skuId].dates);
      if (dk.length) {
        skuMap[skuId].latestDate = dk.reduce((a, b) => (a > b ? a : b));
      }
    }
  }

  // 증분 동기화는 시트에 이미 빠져 있는 날짜를 메우지 못한다(동기화 실패나 수동 편집으로
  // 생긴 구멍이 0 으로 굳는다). 시트가 비었거나 기대 날짜 수보다 적으면 전체 이력으로 다시 쓴다.
  if (opts && opts.partial && opts.fetchAll) {
    const expected = opts.expectedDates;
    const missing = existingRows.length < 2
      || (typeof expected === 'number' && expected > 0 && existingDates.length < expected);
    if (missing) {
      const full = await opts.fetchAll();
      if (full && full.length) {
        console.log('[SHEETS] ' + brandName + ': 시트 날짜 ' + existingDates.length + '/' + expected
          + ' — 전체 이력 ' + full.length + '행으로 다시 씁니다');
        rows = full;
      }
    }
  }

  // 4) 새 데이터 병합 (제외된 SKU는 건너뜀)
  for (const row of rows) {
    const skuId = String(row.sku_id || '').trim();
    if (!skuId) continue;
    if (excludeMap[skuId]) continue;

    const dateRaw = row.date;
    const dateKey = dateRaw ? dateRaw.slice(5) : null;
    if (!dateKey) continue;

    if (!skuMap[skuId]) {
      skuMap[skuId] = { name: row.sku_name || '', stock: '', status: '', latestDate: '', dates: {} };
    }
    skuMap[skuId].dates[dateKey] = Number(row.sales) || 0;

    if (!skuMap[skuId].latestDate || dateKey > skuMap[skuId].latestDate) {
      skuMap[skuId].latestDate = dateKey;
      if (row.stock !== undefined && row.stock !== null && row.stock !== '') {
        skuMap[skuId].stock = row.stock;
      }
      if (row.status !== undefined && row.status !== null && row.status !== '') {
        skuMap[skuId].status = row.status;
      }
    }
  }

  // 5) 전체 날짜 목록 생성 및 정렬
  const allDatesSet = new Set();
  for (const sku of Object.values(skuMap)) {
    for (const d of Object.keys(sku.dates)) {
      allDatesSet.add(d);
    }
  }
  const allDates = [...allDatesSet].sort((a, b) => {
    const [am, ad] = a.split('-').map(Number);
    const [bm, bd] = b.split('-').map(Number);
    if (am !== bm) return am - bm;
    return ad - bd;
  });

  // 6) 헤더 행
  const headerRow = ['제외', 'SKU ID', 'SKU명', '재고', '상태', ...allDates];

  // 7) 합계 행 (제외=Y인 행은 합계에서 빠지도록 SUMPRODUCT 사용)
  const sumRow = ['', '합계', '', '', ''];
  for (let ci = 0; ci < allDates.length; ci++) {
    const col = colToA1(fixedCols + ci);
    const exCol = colToA1(0);
    sumRow.push(`=SUMPRODUCT((${exCol}3:${exCol}<>"Y")*(${col}3:${col}))`);
  }

  // 8) SKU 행 (제외된 상품은 맨 아래로 정렬)
  const skuIds = Object.keys(skuMap).sort((a, b) => {
    const aExcluded = excludeMap[a] ? 1 : 0;
    const bExcluded = excludeMap[b] ? 1 : 0;
    if (aExcluded !== bExcluded) return aExcluded - bExcluded;
    const na = skuMap[a].name || '';
    const nb = skuMap[b].name || '';
    return na.localeCompare(nb, 'ko');
  });

  const dataRows = skuIds.map(skuId => {
    const sku = skuMap[skuId];
    const row = [excludeMap[skuId] || '', skuId, sku.name, sku.stock || '', sku.status || ''];
    for (const d of allDates) {
      row.push(sku.dates[d] !== undefined ? sku.dates[d] : 0);
    }
    return row;
  });

  // 9) 전체 데이터 쓰기
  const allRows = [headerRow, sumRow, ...dataRows];
  const totalCols = fixedCols + allDates.length;
  const totalRows = allRows.length;

  // clear를 먼저 하면 update가 실패했을 때 시트가 통째로 빈 채로 남는다.
  // 덮어쓰기를 먼저 하고, 이전 데이터가 더 넓었던 잔여 영역만 뒤에서 지운다.
  await sheets.spreadsheets.values.update({
    spreadsheetId: SPREADSHEET_ID,
    range: `${brandName}!A1`,
    valueInputOption: 'USER_ENTERED',
    requestBody: { values: allRows }
  });

  const prevRowCount = existingRows.length;
  const prevColCount = existingRows.reduce((m, r) => Math.max(m, r.length), 0);
  const leftoverRanges = [];
  if (prevRowCount > totalRows) {
    const lastCol = colToA1(Math.max(prevColCount, totalCols) - 1);
    leftoverRanges.push(`${brandName}!A${totalRows + 1}:${lastCol}${prevRowCount}`);
  }
  if (prevColCount > totalCols) {
    leftoverRanges.push(`${brandName}!${colToA1(totalCols)}1:${colToA1(prevColCount - 1)}${totalRows}`);
  }
  if (leftoverRanges.length) {
    await sheets.spreadsheets.values.batchClear({
      spreadsheetId: SPREADSHEET_ID,
      requestBody: { ranges: leftoverRanges }
    });
  }

  // 10) 서식 적용
  const requests = [];

  if (existing) {
    requests.push({ clearBasicFilter: { sheetId } });

    // 조건부서식은 아래에서 매번 새로 추가되므로 기존 규칙을 먼저 전부 제거한다.
    // (제거하지 않으면 동기화 1회당 2개씩 영구 누적되어 시트가 점점 느려진다)
    const prevRuleCount = (existing.conditionalFormats || []).length;
    for (let i = prevRuleCount - 1; i >= 0; i--) {
      requests.push({ deleteConditionalFormatRule: { sheetId, index: i } });
    }

    // 실데이터보다 커진 빈 그리드는 잘라낸다
    const grid = existing.properties.gridProperties || {};
    if (grid.rowCount > totalRows + 2) {
      requests.push({ deleteDimension: { range: { sheetId, dimension: 'ROWS', startIndex: totalRows + 2, endIndex: grid.rowCount } } });
    }
    if (grid.columnCount > totalCols) {
      requests.push({ deleteDimension: { range: { sheetId, dimension: 'COLUMNS', startIndex: totalCols, endIndex: grid.columnCount } } });
    }
  }

  requests.push({
    repeatCell: {
      range: { sheetId, startRowIndex: 0, endRowIndex: totalRows, startColumnIndex: 0, endColumnIndex: totalCols },
      cell: {
        userEnteredFormat: {
          backgroundColor: { red: 1, green: 1, blue: 1 },
          textFormat: { bold: false, foregroundColor: { red: 0, green: 0, blue: 0 } }
        }
      },
      fields: 'userEnteredFormat(backgroundColor,textFormat)'
    }
  });

  requests.push({
    updateSheetProperties: {
      properties: { sheetId, gridProperties: { frozenRowCount: 2, frozenColumnCount: 5 } },
      fields: 'gridProperties.frozenRowCount,gridProperties.frozenColumnCount'
    }
  });

  requests.push({
    repeatCell: {
      range: { sheetId, startRowIndex: 0, endRowIndex: 1, startColumnIndex: 0, endColumnIndex: totalCols },
      cell: {
        userEnteredFormat: {
          backgroundColor: bc.header,
          textFormat: { bold: true, foregroundColor: bc.headerText },
          horizontalAlignment: 'CENTER'
        }
      },
      fields: 'userEnteredFormat(backgroundColor,textFormat,horizontalAlignment)'
    }
  });

  requests.push({
    repeatCell: {
      range: { sheetId, startRowIndex: 1, endRowIndex: 2, startColumnIndex: 0, endColumnIndex: totalCols },
      cell: {
        userEnteredFormat: {
          backgroundColor: { red: 1, green: 0.95, blue: 0.8 },
          textFormat: { bold: true },
          horizontalAlignment: 'CENTER'
        }
      },
      fields: 'userEnteredFormat(backgroundColor,textFormat,horizontalAlignment)'
    }
  });

  requests.push({
    repeatCell: {
      range: { sheetId, startRowIndex: 2, endRowIndex: totalRows, startColumnIndex: fixedCols, endColumnIndex: totalCols },
      cell: { userEnteredFormat: { horizontalAlignment: 'CENTER' } },
      fields: 'userEnteredFormat.horizontalAlignment'
    }
  });

  requests.push({
    repeatCell: {
      range: { sheetId, startRowIndex: 2, endRowIndex: totalRows, startColumnIndex: 0, endColumnIndex: 1 },
      cell: { userEnteredFormat: { horizontalAlignment: 'CENTER' } },
      fields: 'userEnteredFormat.horizontalAlignment'
    }
  });

  requests.push({
    addConditionalFormatRule: {
      rule: {
        ranges: [{ sheetId, startRowIndex: 2, endRowIndex: totalRows, startColumnIndex: fixedCols, endColumnIndex: totalCols }],
        booleanRule: {
          condition: { type: 'NUMBER_GREATER', values: [{ userEnteredValue: '0' }] },
          format: { backgroundColor: bc.light }
        }
      },
      index: 0
    }
  });

  requests.push({
    addConditionalFormatRule: {
      rule: {
        ranges: [{ sheetId, startRowIndex: 2, endRowIndex: totalRows, startColumnIndex: 0, endColumnIndex: totalCols }],
        booleanRule: {
          condition: { type: 'CUSTOM_FORMULA', values: [{ userEnteredValue: '=$A3="Y"' }] },
          format: {
            backgroundColor: { red: 0.85, green: 0.85, blue: 0.85 },
            textFormat: { foregroundColor: { red: 0.6, green: 0.6, blue: 0.6 } }
          }
        }
      },
      index: 1
    }
  });

  requests.push({
    setBasicFilter: {
      filter: {
        range: { sheetId, startRowIndex: 1, endRowIndex: totalRows, startColumnIndex: 0, endColumnIndex: totalCols }
      }
    }
  });

  requests.push(
    { updateDimensionProperties: { range: { sheetId, dimension: 'COLUMNS', startIndex: 0, endIndex: 1 }, properties: { pixelSize: 50 }, fields: 'pixelSize' } },
    { updateDimensionProperties: { range: { sheetId, dimension: 'COLUMNS', startIndex: 1, endIndex: 2 }, properties: { pixelSize: 120 }, fields: 'pixelSize' } },
    { updateDimensionProperties: { range: { sheetId, dimension: 'COLUMNS', startIndex: 2, endIndex: 3 }, properties: { pixelSize: 250 }, fields: 'pixelSize' } },
    { updateDimensionProperties: { range: { sheetId, dimension: 'COLUMNS', startIndex: 3, endIndex: 5 }, properties: { pixelSize: 80 }, fields: 'pixelSize' } },
    { updateDimensionProperties: { range: { sheetId, dimension: 'COLUMNS', startIndex: fixedCols, endIndex: totalCols }, properties: { pixelSize: 60 }, fields: 'pixelSize' } }
  );

  const CHUNK = 500;
  for (let i = 0; i < requests.length; i += CHUNK) {
    await sheets.spreadsheets.batchUpdate({
      spreadsheetId: SPREADSHEET_ID,
      requestBody: { requests: requests.slice(i, i + CHUNK) }
    });
  }

  console.log(`[SHEETS] ${brandName} synced: ${skuIds.length} SKUs × ${allDates.length} dates, excluded: ${Object.keys(excludeMap).length}`);
}


async function syncDailyTrend(brandRows) {
  const sheets = await getSheetsAsync();
  const title = 'daily_trend';
  let sheetId;

  try {
    const meta = await sheets.spreadsheets.get({ spreadsheetId: SPREADSHEET_ID });
    const found = meta.data.sheets.find(s => s.properties.title === title);
    if (found) {
      sheetId = found.properties.sheetId;
    } else {
      const addRes = await sheets.spreadsheets.batchUpdate({
        spreadsheetId: SPREADSHEET_ID,
        requestBody: { requests: [{ addSheet: { properties: { title } } }] }
      });
      sheetId = addRes.data.replies[0].addSheet.properties.sheetId;
    }
  } catch (e) { console.error('Sheet check error:', e.message); return; }

  // 브랜드 순서 고정
  const BRAND_ORDER = ['아리코', '윰', '건우코리아'];
  const allBrands = Object.keys(brandRows);
  const allDates = new Set();
  for (const b of allBrands) for (const r of brandRows[b]) allDates.add(r.date);

  const brands = BRAND_ORDER.filter(b => allBrands.includes(b));
  allBrands.forEach(b => { if (!brands.includes(b)) brands.push(b); });

  const datesDesc = [...allDates].sort().reverse();
  const maps = {};
  for (const b of brands) {
    maps[b] = {};
    for (const r of (brandRows[b] || [])) maps[b][r.date] = (maps[b][r.date] || 0) + r.totalSales;
  }
  const header = ['date', ...brands, 'total'];

  function sumBrandInDateRange(map, start, end) {
    let s = 0;
    for (const d of Object.keys(map)) {
      if (d >= start && d <= end) s += Number(map[d]) || 0;
    }
    return s;
  }

  const latestDate = datesDesc[0] || '';
  const start7 = latestDate ? addDaysIso(latestDate, -6) : '';
  const brandSums7 = brands.map(b => (latestDate ? sumBrandInDateRange(maps[b], start7, latestDate) : 0));
  const total7 = brandSums7.reduce((a, c) => a + c, 0);
  const sum7Row = latestDate
    ? [`최근7일 (${start7}~${latestDate})`, ...brandSums7, total7]
    : ['최근7일 (데이터 없음)', ...brands.map(() => 0), 0];
  const avg7Row = ['일평균 (÷7)', ...brandSums7.map(s => Math.round(s / 7)), Math.round(total7 / 7)];
  const sepRow = new Array(header.length).fill('');
  sepRow[0] = '▼ 일별 상세';

  // 일별 데이터 + 주간 합계 행 (역순: 최신일 → 과거)
  const dataRows = [];
  let weekSums = brands.map(() => 0);
  let weekTotal = 0;
  let weekDayCount = 0;

  for (let di = 0; di < datesDesc.length; di++) {
    const d = datesDesc[di];
    const vals = brands.map(b => maps[b][d] || 0);
    const rowTotal = vals.reduce((a, c) => a + c, 0);
    dataRows.push([d, ...vals, rowTotal]);

    vals.forEach((v, i) => { weekSums[i] += v; });
    weekTotal += rowTotal;
    weekDayCount++;

    const dow = new Date(d + 'T12:00:00Z').getUTCDay();
    if (dow === 0 || di === datesDesc.length - 1) {
      const label = weekDayCount + '일 합계';
      const avgRow = brands.map((b, i) => Math.round(weekSums[i] / weekDayCount));
      const avgTotal = Math.round(weekTotal / weekDayCount);
      dataRows.push([label, ...weekSums, weekTotal]);
      dataRows.push(['일평균(÷' + weekDayCount + ')', ...avgRow, avgTotal]);
      weekSums = brands.map(() => 0);
      weekTotal = 0;
      weekDayCount = 0;
    }
  }

  const allTrendRows = [header, sum7Row, avg7Row, sepRow, ...dataRows];

  try {
    await sheets.spreadsheets.values.clear({ spreadsheetId: SPREADSHEET_ID, range: title + '!A:Z' });
    await sheets.spreadsheets.values.update({
      spreadsheetId: SPREADSHEET_ID, range: title + '!A1',
      valueInputOption: 'RAW', requestBody: { values: allTrendRows }
    });
    console.log('[Sheets] daily_trend: ' + dataRows.length + ' rows (일별+주간) + 7일 요약');
  } catch (e) { console.error('[Sheets] trend error:', e.message); return; }

  // ── 데일리트렌드 서식 ──
  if (sheetId == null) return;

  const totalCols = header.length;
  const totalRows = allTrendRows.length;
  const dataStartRow = 4; // 헤더(0) + 최근7일합(1) + 일평균(2) + 구분(3) + 일별(4~)
  const brandColColors = brands.map(b => getBrandColor(b));
  const requests = [];

  // 고정 행/열 — 요약·구분선까지 고정
  requests.push({
    updateSheetProperties: {
      properties: { sheetId, gridProperties: { frozenRowCount: 4, frozenColumnCount: 1 } },
      fields: 'gridProperties.frozenRowCount,gridProperties.frozenColumnCount'
    }
  });

  // 헤더 — date 열
  requests.push({
    repeatCell: {
      range: { sheetId, startRowIndex: 0, endRowIndex: 1, startColumnIndex: 0, endColumnIndex: 1 },
      cell: {
        userEnteredFormat: {
          backgroundColor: { red: 0.3, green: 0.3, blue: 0.3 },
          textFormat: { bold: true, foregroundColor: { red: 1, green: 1, blue: 1 } },
          horizontalAlignment: 'CENTER'
        }
      },
      fields: 'userEnteredFormat(backgroundColor,textFormat,horizontalAlignment)'
    }
  });

  // 헤더 — 각 브랜드 열
  for (let i = 0; i < brands.length; i++) {
    const color = brandColColors[i];
    requests.push({
      repeatCell: {
        range: { sheetId, startRowIndex: 0, endRowIndex: 1, startColumnIndex: i + 1, endColumnIndex: i + 2 },
        cell: {
          userEnteredFormat: {
            backgroundColor: color.header,
            textFormat: { bold: true, foregroundColor: color.headerText },
            horizontalAlignment: 'CENTER'
          }
        },
        fields: 'userEnteredFormat(backgroundColor,textFormat,horizontalAlignment)'
      }
    });
  }

  // 헤더 — total 열
  requests.push({
    repeatCell: {
      range: { sheetId, startRowIndex: 0, endRowIndex: 1, startColumnIndex: totalCols - 1, endColumnIndex: totalCols },
      cell: {
        userEnteredFormat: {
          backgroundColor: { red: 0.2, green: 0.2, blue: 0.2 },
          textFormat: { bold: true, foregroundColor: { red: 1, green: 1, blue: 1 } },
          horizontalAlignment: 'CENTER'
        }
      },
      fields: 'userEnteredFormat(backgroundColor,textFormat,horizontalAlignment)'
    }
  });

  // 최근 7일 합계·일평균 행 (대시보드 7일 합계/÷7 과 동일 윈도우)
  requests.push({
    repeatCell: {
      range: { sheetId, startRowIndex: 1, endRowIndex: 3, startColumnIndex: 0, endColumnIndex: totalCols },
      cell: {
        userEnteredFormat: {
          backgroundColor: { red: 1, green: 0.97, blue: 0.88 },
          textFormat: { bold: true },
          horizontalAlignment: 'CENTER'
        }
      },
      fields: 'userEnteredFormat(backgroundColor,textFormat,horizontalAlignment)'
    }
  });

  // 일별 구분 행
  requests.push({
    repeatCell: {
      range: { sheetId, startRowIndex: 3, endRowIndex: 4, startColumnIndex: 0, endColumnIndex: totalCols },
      cell: {
        userEnteredFormat: {
          backgroundColor: { red: 0.94, green: 0.94, blue: 0.94 },
          textFormat: { bold: true, foregroundColor: { red: 0.35, green: 0.35, blue: 0.35 } },
          horizontalAlignment: 'LEFT'
        }
      },
      fields: 'userEnteredFormat(backgroundColor,textFormat,horizontalAlignment)'
    }
  });

  if (totalRows > dataStartRow) {
    // 데이터 — 각 브랜드 열 연한 컬러 (일별만)
    for (let i = 0; i < brands.length; i++) {
      const color = brandColColors[i];
      requests.push({
        repeatCell: {
          range: { sheetId, startRowIndex: dataStartRow, endRowIndex: totalRows, startColumnIndex: i + 1, endColumnIndex: i + 2 },
          cell: {
            userEnteredFormat: {
              backgroundColor: color.light,
              horizontalAlignment: 'CENTER'
            }
          },
          fields: 'userEnteredFormat(backgroundColor,horizontalAlignment)'
        }
      });
    }

    // date 열 가운데 정렬 (일별)
    requests.push({
      repeatCell: {
        range: { sheetId, startRowIndex: dataStartRow, endRowIndex: totalRows, startColumnIndex: 0, endColumnIndex: 1 },
        cell: { userEnteredFormat: { horizontalAlignment: 'CENTER' } },
        fields: 'userEnteredFormat.horizontalAlignment'
      }
    });

    // total 열 — 회색 + 볼드 (일별)
    requests.push({
      repeatCell: {
        range: { sheetId, startRowIndex: dataStartRow, endRowIndex: totalRows, startColumnIndex: totalCols - 1, endColumnIndex: totalCols },
        cell: {
          userEnteredFormat: {
            backgroundColor: { red: 0.92, green: 0.92, blue: 0.92 },
            textFormat: { bold: true },
            horizontalAlignment: 'CENTER'
          }
        },
        fields: 'userEnteredFormat(backgroundColor,textFormat,horizontalAlignment)'
      }
    });

    // 주간 합계·일평균 행 — 노란 배경
    let rowIdx = dataStartRow;
    for (let di = 0; di < dataRows.length; di++) {
      const firstCell = String(dataRows[di][0]);
      if (firstCell.includes('합계') || firstCell.includes('일평균')) {
        requests.push({
          repeatCell: {
            range: { sheetId, startRowIndex: rowIdx, endRowIndex: rowIdx + 1, startColumnIndex: 0, endColumnIndex: totalCols },
            cell: {
              userEnteredFormat: {
                backgroundColor: { red: 1, green: 1, blue: 0.6 },
                textFormat: { bold: true },
                horizontalAlignment: 'CENTER'
              }
            },
            fields: 'userEnteredFormat(backgroundColor,textFormat,horizontalAlignment)'
          }
        });
      }
      rowIdx++;
    }
  }

  // 열 너비
  requests.push(
    { updateDimensionProperties: { range: { sheetId, dimension: 'COLUMNS', startIndex: 0, endIndex: 1 }, properties: { pixelSize: 110 }, fields: 'pixelSize' } },
    { updateDimensionProperties: { range: { sheetId, dimension: 'COLUMNS', startIndex: 1, endIndex: totalCols }, properties: { pixelSize: 90 }, fields: 'pixelSize' } }
  );

  try {
    await sheets.spreadsheets.batchUpdate({
      spreadsheetId: SPREADSHEET_ID,
      requestBody: { requests }
    });
    console.log('[Sheets] daily_trend formatted');
  } catch (e) {
    console.error('[Sheets] trend format error:', e.message);
  }
}


const Busboy = require('busboy');
const { parse } = require('csv-parse');
const { getDb } = require('../db');
const { refreshAfterUpload, loadBrandDaily } = require('../agg');

const BATCH_SIZE = 800;

/**
 * 한 브랜드를 부르는 이름들. 파일 이름에도 쓰고, CSV 「브랜드」 칸 값을 맞출 때도 쓴다.
 *
 * ★ 실제로 쓰는 이름을 다 적어 둔다(사용자, 2026-12-08):
 *     윰   = 윰 · 윰스 · EUMES         아리코 = 아리코 · aryko      건우 = 건우 · gunu
 *   「윰스」는 「윰」에 걸리고, aryko 와 EUMES 는 여태 없어서 못 걸렸다.
 *   EUMES 가 여기 들어오면 CSV 칸에 EUMES 라고 적혀 와도 윰으로 받는다.
 * 한글은 그대로, 영문은 소문자로 견준다.
 */
const BRAND_ALIASES = [
  { brand: '건우코리아', ko: ['건우'], en: ['gunu', 'gunwoo', 'geonwoo'] },
  { brand: '아리코', ko: ['아리코'], en: ['aryko', 'arico', 'ariko'] },
  { brand: '윰', ko: ['윰', '윰스'], en: ['eumes', 'yum'] },
];

function detectBrandFromFilename(name) {
  if (!name) return null;
  const n = name.normalize('NFC');
  const lower = n.toLowerCase();
  for (const { brand, ko, en } of BRAND_ALIASES) {
    if (ko.some((k) => n.includes(k)) || en.some((k) => lower.includes(k))) return brand;
  }
  return null;
}

/**
 * ★ 브랜드는 SKU 에 붙어 있다 — 파일이 뭐라 하든 쓰던 브랜드를 지킨다.
 *
 * 파일 이름에 브랜드가 없으면 CSV 의 「브랜드」 칸을 그대로 쓴다(rowFromRecord).
 * 그런데 그 칸은 **쿠팡에 등록된 상품 브랜드**(둔파이·후펫·EUMES·브랜드없음…)라
 * 우리가 쓰는 허브 이름(아리코·윰·건우코리아)이 아니다.
 * 2026-12-07 에 윰 파일 하나가 이름에 「윰」 없이 올라와, 윰 SKU 377 종이
 * 8 개 브랜드로 흩어졌다 — 그날 하루만 시트가 8 장 더 생겼다.
 *
 * 그래서 **한 번이라도 적힌 적 있는 SKU 는 그 SKU 가 제일 많이 쓰던 브랜드로 되돌린다.**
 * 처음 보는 SKU 만 CSV 칸을 따른다. 파일 이름이 브랜드를 말해 주면 그건 사람이 정한 것이라 손대지 않는다.
 */
const BRAND_LOOKUP_CHUNK = 900;

async function historyBrandMap(db, skuIds) {
  const map = new Map();
  for (let i = 0; i < skuIds.length; i += BRAND_LOOKUP_CHUNK) {
    const chunk = skuIds.slice(i, i + BRAND_LOOKUP_CHUNK);
    const marks = chunk.map(() => '?').join(',');
    const r = await db.execute({
      sql: `SELECT sku_id, brand, COUNT(*) AS n FROM sales
             WHERE sku_id IN (${marks}) GROUP BY sku_id, brand`,
      args: chunk,
    });
    for (const row of r.rows) {
      const key = String(row.sku_id);
      const n = Number(row.n) || 0;
      const cur = map.get(key);
      if (!cur || n > cur.n) map.set(key, { brand: row.brand, n });
    }
  }
  return map;
}

/**
 * 이 줄들을 덮어쓰기 **전에** 그 자리에 적혀 있던 (브랜드, 날짜).
 * sales 는 (date, sku_id) 한 줄이라 다시 올리면 브랜드가 바뀐다 — 옛 브랜드 쪽 집계도 다시 세야 한다.
 */
async function displacedPairs(db, rows) {
  const byDate = new Map();
  for (const r of rows) {
    if (!r.date || !r.sku_id) continue;
    if (!byDate.has(r.date)) byDate.set(r.date, []);
    byDate.get(r.date).push(String(r.sku_id));
  }
  const out = [];
  for (const [date, ids] of byDate) {
    for (let i = 0; i < ids.length; i += BRAND_LOOKUP_CHUNK) {
      const chunk = ids.slice(i, i + BRAND_LOOKUP_CHUNK);
      const r = await db.execute({
        sql: `SELECT DISTINCT brand FROM sales
               WHERE date = ? AND sku_id IN (${chunk.map(() => '?').join(',')})`,
        args: [date, ...chunk],
      });
      for (const row of r.rows) if (row.brand) out.push({ brand: row.brand, date });
    }
  }
  return out;
}

/** 쓰던 브랜드로 되돌린다 — 되돌린 줄들을 돌려준다(행을 그 자리에서 고친다) */
async function keepHistoryBrand(db, rows) {
  const ids = [...new Set(rows.map((r) => String(r.sku_id)))];
  if (!ids.length) return [];
  const hist = await historyBrandMap(db, ids);
  const moved = [];
  for (const r of rows) {
    const h = hist.get(String(r.sku_id));
    if (!h || !h.brand || h.brand === r.brand) continue;
    moved.push({ sku_id: r.sku_id, from: r.brand, to: h.brand });
    r.brand = h.brand;
  }
  return moved;
}

/**
 * ★ 파일 이름이 엉뚱한 브랜드를 말하면 막는다.
 *
 * 이름에서 브랜드를 찾으면 그건 사람이 정한 것이라 그대로 따른다 — 그래서 **윰 파일을
 * 「아리코_…」 로 저장해 올리면 윰 줄 전부가 아리코가 된다.** 흩어지는 것보다 나쁘다.
 * 그 줄들이 평소 쓰던 브랜드와 크게 어긋나면 넣지 않고 되돌려보낸다.
 * 정말 브랜드를 옮기는 중이면 주소에 ?force=1 을 붙인다.
 */
const MISLABEL_MIN_ROWS = 20;     // 이만큼은 알아야 판단한다
const MISLABEL_RATIO = 0.5;       // 아는 줄의 절반 넘게 어긋나면 막는다

async function detectMislabel(db, rows, fileBrand) {
  const ids = [...new Set(rows.map((r) => String(r.sku_id)))];
  if (ids.length < MISLABEL_MIN_ROWS) return null;
  const hist = await historyBrandMap(db, ids);
  let known = 0;
  const disagree = new Map();
  for (const id of ids) {
    const h = hist.get(id);
    if (!h || !h.brand) continue;
    known += 1;
    if (h.brand === fileBrand) continue;
    disagree.set(h.brand, (disagree.get(h.brand) || 0) + 1);
  }
  if (known < MISLABEL_MIN_ROWS) return null;
  let off = 0;
  for (const n of disagree.values()) off += n;
  if (off / known <= MISLABEL_RATIO) return null;
  const who = [...disagree.entries()].sort((a, b) => b[1] - a[1])
    .map(([b, n]) => `${b} ${n}종`).join(', ');
  return { known, off, who };
}

/** CSV 브랜드 컬럼 값을 시트 이름과 동일한 표기로 맞춘다 */
function normalizeBrand(value) {
  const raw = value == null ? '' : String(value).trim();
  if (!raw) return '';
  return detectBrandFromFilename(raw) || raw;
}

function normalizeHeader(cell) {
  const s = String(cell ?? '').trim().replace(/^\ufeff/, '');
  const u = s.toLowerCase();
  if (s === '날짜') return 'date';
  if (s === '브랜드') return 'brandCsv';
  if (u === 'sku id' || u === 'skuid' || u === 'sku_id') return 'sku_id';
  if (/^sku\s*명$/i.test(s)) return 'sku_name';
  if (s === '판매량' || s === '출고수량') return 'sales';
  if (s === '재고' || s === '현재재고수량') return 'stock';
  if (s === '상태' || s === '발주가능상태') return 'status';
  if (s === '품절여부') return 'outOfStock';
  return s;
}

function pickColumns(header) {
  return header.map(normalizeHeader);
}

function toISODate(v) {
  if (v == null || v === '') return null;
  const s = String(v).trim().replace(/\./g, '-').replace(/\//g, '-');
  const m8 = s.match(/^(\d{4})(\d{2})(\d{2})$/);
  if (m8) return `${m8[1]}-${m8[2]}-${m8[3]}`;
  const m = s.match(/^(\d{4})-(\d{1,2})-(\d{1,2})/);
  if (m) return `${m[1]}-${m[2].padStart(2, '0')}-${m[3].padStart(2, '0')}`;
  const m2 = s.match(/^(\d{1,2})-(\d{1,2})-(\d{4})/);
  if (m2) return `${m2[3]}-${m2[1].padStart(2, '0')}-${m2[2].padStart(2, '0')}`;
  return s.length >= 10 ? s.slice(0, 10) : s;
}

function num(v, def = 0) {
  if (v == null || v === '') return def;
  const n = parseInt(String(v).replace(/,/g, '').trim(), 10);
  return Number.isFinite(n) ? n : def;
}

const UPSERT_SQL = `INSERT INTO sales (date, brand, sku_id, sku_name, sales, stock, status, oos_flag, revenue)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(date, sku_id) DO UPDATE SET
  brand = excluded.brand,
  sku_name = excluded.sku_name,
  sales = excluded.sales,
  stock = excluded.stock,
  status = excluded.status,
  oos_flag = excluded.oos_flag,
  revenue = excluded.revenue`;

function mergeRows(rows) {
  const map = new Map();
  for (const r of rows) {
    const key = `${r.date}|${r.sku_id}`;
    if (map.has(key)) {
      const existing = map.get(key);
      existing.sales += r.sales;
      if (r.stock != null && (existing.stock == null || r.stock > existing.stock)) {
        existing.stock = r.stock;
      }
      if (r.sku_name) existing.sku_name = r.sku_name;
      if (r.status) existing.status = r.status;
      if (r.brand) existing.brand = r.brand;
      if (r.oos_flag != null && String(r.oos_flag).trim() !== '') existing.oos_flag = r.oos_flag;
    } else {
      map.set(key, { ...r });
    }
  }
  return [...map.values()];
}

async function flushBatch(db, batch) {
  if (!batch.length) return;
  const stmts = batch.map((row) => ({
    sql: UPSERT_SQL,
    args: [row.date, row.brand, row.sku_id, row.sku_name, row.sales, row.stock, row.status, row.oos_flag ?? '', row.revenue],
  }));
  await db.batch(stmts);
}

function rowFromRecord(rec, fileBrand) {
  const date = toISODate(rec.date);
  const sku_id = rec.sku_id != null ? String(rec.sku_id).trim() : '';
  if (!date || !sku_id) return null;

  // 헤더 정규화가 '브랜드'를 brandCsv로 바꾸므로 rec.brand는 항상 비어 있다.
  const brand = fileBrand || normalizeBrand(rec.brandCsv || rec.brand || rec['브랜드']);
  const sku_name = rec.sku_name != null ? String(rec.sku_name).trim() : '';
  const sales = num(rec.sales, 0);
  const stockVal = rec.stock;
  const stock = stockVal === '' || stockVal == null ? null : num(stockVal, 0);
 
  const status = rec.status != null ? String(rec.status).trim() : '';
  const oosRaw = rec.outOfStock != null ? String(rec.outOfStock).trim().toUpperCase() : '';
  let oos_flag = '';
  if (oosRaw === 'Y' || oosRaw === 'YES') oos_flag = 'Y';
  else if (oosRaw === 'N' || oosRaw === 'NO') oos_flag = 'N';

  return { date, brand, sku_id, sku_name, sales, stock, status, oos_flag, revenue: 0 };
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let d = '';
    req.on('data', (c) => { d += c; });
    req.on('end', () => resolve(d));
    req.on('error', reject);
  });
}

module.exports = async (req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'POST,OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  if (req.method === 'OPTIONS') return res.status(200).end();

  if (req.method === 'POST' && req.query && req.query.syncOnly === '1') {
    try {
      const body = JSON.parse(await readBody(req));
      const { brand, type, from, to } = body;
      const db = getDb();

      if (type === 'brand' && brand) {
        const shape = (rows) => rows.map((r) => ({
          date: r.date, sku_id: r.sku_id, sku_name: r.sku_name,
          sales: Number(r.sales) || 0, stock: r.stock, status: r.status,
        }));
        const SELECT = 'SELECT date, sku_id, sku_name, sales, stock, status FROM sales WHERE brand = ?';
        const ORDER = ' ORDER BY date DESC, sku_id';

        // 시트 동기화는 날짜 단위 upsert 라 이번에 올라온 날짜만 넘기면 된다.
        // 브랜드 전체 이력은 시트가 비어 복구가 필요할 때만 읽는다.
        const fetchAll = async () => shape(
          (await db.execute({ sql: SELECT + ORDER, args: [brand] })).rows);

        const isIso = (x) => /^\d{4}-\d{2}-\d{2}$/.test(String(x || ''));
        const partial = isIso(from) && isIso(to);
        let rows;
        let expectedDates = null;
        if (partial) {
          rows = shape((await db.execute({
            sql: SELECT + ' AND date >= ? AND date <= ?' + ORDER,
            args: [brand, from, to],
          })).rows);
          // 시트는 MM-DD 를 컬럼으로 쓰므로 같은 기준으로 기대 날짜 수를 센다.
          // agg_brand_daily 는 (brand, date) 라 브랜드당 수백 행만 읽는다.
          try {
            const r = await db.execute({
              sql: 'SELECT COUNT(DISTINCT substr(date, 6)) AS c FROM agg_brand_daily WHERE brand = ?',
              args: [brand],
            });
            expectedDates = Number(r.rows[0]?.c) || null;
          } catch (e) { /* 집계 테이블이 없으면 검사를 건너뛴다 */ }
        } else {
          rows = await fetchAll();
        }

        await syncBrandSheet(brand, rows, { partial, fetchAll, expectedDates });
        return res.status(200).json({ ok: true, rows: rows.length, expectedDates, message: `${brand} 시트 동기화 완료` });
      }

      if (type === 'trend') {
        const trendRows = await loadBrandDaily(db, '0000-01-01', '9999-12-31');
        const trendByBrand = {};
        for (const r of trendRows) {
          if (!trendByBrand[r.brand]) trendByBrand[r.brand] = [];
          trendByBrand[r.brand].push({ date: r.date, totalSales: Number(r.sales) || 0 });
        }
        await syncDailyTrend(trendByBrand);
        return res.status(200).json({ ok: true, message: '트렌드 동기화 완료' });
      }

      return res.status(400).json({ error: 'type required (brand or trend)' });
    } catch (e) {
      console.error('[syncOnly error]', e.message);
      return res.status(500).json({ error: e.message });
    }
  }

  if (req.method !== 'POST') {
    res.setHeader('Allow', 'POST');
    return res.status(405).json({ error: 'Method Not Allowed' });
  }

  let totalRows = 0;
  let fileBrandFromName = null;
  const allParsedRows = [];
  const brandKept = [];
  const displaced = [];
  let mislabel = null;
  const force = !!(req.query && (req.query.force === '1' || req.query.force === 'true'));

  try {
    const db = getDb();
    await db.execute(`CREATE TABLE IF NOT EXISTS sku_exclude (
      sku_id TEXT PRIMARY KEY,
      sku_name TEXT,
      brand TEXT,
      excluded_at TEXT DEFAULT (datetime('now'))
    )`);
    const bb = Busboy({ headers: req.headers, defParamCharset: 'utf8' });

    const done = new Promise((resolve, reject) => {
      let chain = Promise.resolve();

      bb.on('file', (fieldname, fileStream, info) => {
        const filename = (info && info.filename) || '';
        console.log('[UPLOAD] raw filename:', filename);
        console.log('[UPLOAD] info object:', JSON.stringify(info));
        fileBrandFromName = detectBrandFromFilename(filename);
        console.log('[UPLOAD] detected brand:', fileBrandFromName);

        const parser = parse({
          columns: pickColumns,
          relax_column_count: true,
          skip_empty_lines: true,
          trim: true,
          bom: true,
        });

        chain = chain.then(async () => {
          const rawRows = [];
          fileStream.on('error', reject);
          fileStream.pipe(parser);

          for await (const rec of parser) {
            const row = rowFromRecord(rec, fileBrandFromName);
            if (!row) continue;
            rawRows.push(row);
          }

          const merged = mergeRows(rawRows);

          // 제외 SKU 필터링
          const exRows = await db.execute('SELECT sku_id FROM sku_exclude');
          const exSet = new Set(exRows.rows.map((r) => String(r.sku_id)));
          const filtered = merged.filter((r) => !exSet.has(String(r.sku_id)));

          if (fileBrandFromName) {
            // ★ 이름이 말하는 브랜드가 그 줄들이 쓰던 브랜드와 크게 어긋나면 넣지 않는다
            if (!force) {
              const bad = await detectMislabel(db, filtered, fileBrandFromName);
              if (bad) {
                mislabel = { fileBrand: fileBrandFromName, ...bad };
                return;                                   // 이 파일은 통째로 안 넣는다
              }
            }
          } else {
            // ★ 파일 이름이 브랜드를 안 말해 주면, CSV 칸보다 **그 SKU 가 쓰던 브랜드**를 믿는다
            const moved = await keepHistoryBrand(db, filtered);
            if (moved.length) {
              brandKept.push(...moved);
              const sample = moved.slice(0, 5).map((m) => `${m.sku_id} ${m.from}→${m.to}`).join(', ');
              console.log(`[UPLOAD] 브랜드 되돌림 ${moved.length}행: ${sample}`);
            }
          }

          // ★ 덮어쓰기 **전에** 그 줄들이 달고 있던 (브랜드, 날짜) 를 적어 둔다 —
          //   잘못 올라간 걸 되돌릴 때 옛 브랜드의 집계도 같이 다시 세야 한다.
          displaced.push(...await displacedPairs(db, filtered));

          totalRows += filtered.length;
          allParsedRows.push(...filtered);

          for (let i = 0; i < filtered.length; i += BATCH_SIZE) {
            await flushBatch(db, filtered.slice(i, i + BATCH_SIZE));
          }
        });
      });

      bb.on('error', reject);
      bb.on('finish', () => chain.then(resolve).catch(reject));
    });

    req.pipe(bb);
    await done;

    // 이름이 엉뚱한 브랜드를 말했다 — 아무것도 안 넣고 까닭을 돌려준다
    if (mislabel) {
      const msg = `파일 이름은 「${mislabel.fileBrand}」라는데, 이 파일 SKU 중 아는 ${mislabel.known}종의 `
        + `${mislabel.off}종이 평소 다른 브랜드입니다(${mislabel.who}). `
        + `넣지 않았습니다 — 파일 이름을 고쳐 다시 올리세요. 정말 브랜드를 옮기는 중이면 /api/upload?force=1 로 올립니다.`;
      console.warn('[UPLOAD] 브랜드 어긋남으로 막음:', msg);
      return res.status(409).json({ error: msg, mislabel });
    }

    // 집계 테이블 갱신. 실패해도 업로드 자체는 성공으로 두되 로그는 남긴다.
    try {
      await refreshAfterUpload(db, allParsedRows, displaced);
    } catch (e) {
      console.error('[UPLOAD] 집계 테이블 갱신 실패:', e.message);
    }

    // 파일명 판별에만 의존하면 이름이 바뀐 파일은 시트 동기화에서 통째로 누락된다.
    // 실제로 저장된 행의 브랜드를 그대로 돌려준다.
    const brands = [...new Set(allParsedRows.map((r) => r.brand).filter(Boolean))];

    // 시트 동기화가 브랜드 전체 이력을 읽지 않도록 이번에 처리한 날짜 범위를 알려준다.
    const brandDates = {};
    for (const r of allParsedRows) {
      if (!r.brand || !r.date) continue;
      const cur = brandDates[r.brand];
      if (!cur) brandDates[r.brand] = { from: r.date, to: r.date };
      else {
        if (r.date < cur.from) cur.from = r.date;
        if (r.date > cur.to) cur.to = r.date;
      }
    }

    return res.status(200).json({
      ok: true,
      rows: totalRows,
      fileBrand: fileBrandFromName,
      brands,
      brandDates,
      brandKept: brandKept.length,
      brandKeptSample: brandKept.slice(0, 5).map((m) => `${m.from}→${m.to}`),
      needSync: true,
      message: `${totalRows.toLocaleString()}행 DB 반영 완료`,
    });
  } catch (e) {
    console.error(e);
    return res.status(500).json({ error: e.message || 'upload failed' });
  }
};