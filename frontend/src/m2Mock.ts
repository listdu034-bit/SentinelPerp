import type { AnalysisResult, AnalysisTask, Opportunity, Case } from "./m2";
import blurSnapshot from '../e2e/fixtures/analysis-blur.json';
import aztecSnapshot from '../e2e/fixtures/analysis-aztec.json';
import explanation from '../e2e/fixtures/analysis-explanation.json';
const demoExplanations = new Map<string, typeof explanation>([[explanation.id, explanation]]);
function ruleExplanation(input: Record<string, unknown> | undefined) {
  const symbol = String(input?.symbol ?? blurSnapshot.symbol), stamp = String(input?.time ?? blurSnapshot.time);
  const aztec = symbol.startsWith('AZTEC-'), snapshot = aztec ? aztecSnapshot : blurSnapshot;
  const row = structuredClone(explanation);
  row.id = `demo-rules-${symbol}-${stamp}`; row.symbol = symbol; row.time = stamp;
  row.fingerprint = snapshot.fingerprint;
  row.triggered_count = snapshot.rules.filter(rule => rule.verdict === 'TRIGGERED').length;
  row.insufficient_count = snapshot.rules.filter(rule => rule.verdict === 'INSUFFICIENT').length;
  row.input.symbol = symbol; row.input.time = stamp; row.input.fingerprint = snapshot.fingerprint;
  for (const target of row.input.rules) {
    const rule = snapshot.rules.find(rule => rule.id === target.id)!;
    target.verdict = rule.verdict; target.label = rule.label;
    if (rule.verdict !== 'TRIGGERED') target.meaning = '';
    target.conditions.forEach((condition, index) => {
      const source = rule.conditions[index]; condition.ok = source.ok; condition.status = source.status;
      if (source.key.includes('_pct_') && source.value !== null) condition.value_display = `${source.value >= 0 ? '+' : '−'}${Math.abs(source.value).toFixed(2)}%`;
    });
    for (const key of ['price_change_pct_24h', 'oi_change_pct_24h'] as const) {
      const value = rule.conditions.find(c => c.key === key)?.value;
      if (value != null && key in target.summary_inputs) Object.assign(target.summary_inputs, {[key]: `${value >= 0 ? '+' : '−'}${Math.abs(value).toFixed(2)}%`});
    }
  }
  row.result.paragraphs = aztec ? ['价格变化 +2.22%、持仓 +14.47%，24h 四象限为中性。多头拥挤规则的前两个条件成立，但资金费率历史不足，结论为数据不足。', '主动成交背离规则未触发；本解读不改变规则结论。'] : row.result.paragraphs.map(p => p.replaceAll('BLUR', symbol.replace('-USDT-SWAP', '')));
  demoExplanations.set(row.id, row);
  return row;
}
const now = Math.floor(Date.now() / 60000) * 60000;
const time = (hours = 0) => new Date(now - hours * 3600000).toISOString();
const result: AnalysisResult = {
  summary:
    "价格突破整理区间，持仓量与主动买盘同步上升。需持续关注突破后的成交量。",
  stages: [
    {
      stage: "accumulation",
      start_time: time(4),
      end_time: time(2),
      confidence: 0.8,
      evidence: "成交量逐步放大，价格区间收窄",
    },
    {
      stage: "markup",
      start_time: time(2),
      end_time: time(),
      confidence: 0.85,
      evidence: "价格突破区间，资金流入增强",
    },
  ],
  turning_points: [
    { time: time(2), kind: "breakout", reason: "放量突破整理区间" },
  ],
};
const tasks: AnalysisTask[] = [
  {
    id: "demo-analysis",
    symbol: "BTC-USDT-SWAP",
    start_time: time(4),
    end_time: time(),
    status: "completed",
    created_at: time(4),
    updated_at: time(),
    result,
    error: null,
  },
];
const opportunities: Opportunity[] = ["BTC", "ETH", "SOL"].map((symbol, i) => ({
  symbol: `${symbol}-USDT-SWAP`,
  stage: "markup",
  confidence: 0.86 - i * 0.08,
  historical_success_rate: i === 2 ? null : 0.74 - i * 0.06,
  labeled_cases: i === 2 ? 0 : 12,
  similarity: 0.9,
  observed_at: time(i),
  expires_at: new Date(now + 600000).toISOString(),
  matches: [
    {
      id: "case-demo",
      symbol: "BTC-USDT-SWAP",
      title: "历史突破案例",
      similarity: 0.9,
      outcome: "success",
    },
  ],
}));
export async function mockRequest(
  method: string,
  path: string,
  data: unknown,
): Promise<unknown> {
  const input = data as Record<string, unknown> | undefined;
  if (path === "/settings/ai-config/status") return { configured: true, provider: "openai", embeddings_enabled: true };
  if (path === '/analysis/rules') return { ...(String(input?.symbol).startsWith('AZTEC') ? aztecSnapshot : blurSnapshot), symbol: input?.symbol ?? blurSnapshot.symbol, time: input?.time ?? blurSnapshot.time };
  if (path === '/analysis/explanations' && method === 'get') return [...demoExplanations.values()].map(({input: _input, ...row}) => row);
  if (path === '/analysis/explanations' && method === 'post') {
    const {input: _input, ...row} = ruleExplanation(input);
    return row;
  }
  if (path.startsWith('/analysis/explanations/')) {
    const archive = demoExplanations.get(decodeURIComponent(path.split('/').pop()!));
    if (!archive) throw new Error('解读不存在');
    if (input?.include_input) return archive;
    const {input: _input, ...row} = archive;
    return row;
  }
  if (path === "/analysis/create") {
    const task: AnalysisTask = {
      id: `demo-${Date.now()}`,
      symbol: String(input?.symbol),
      start_time: String(input?.start_time),
      end_time: String(input?.end_time),
      status: "pending",
      created_at: new Date().toISOString(),
      updated_at: new Date().toISOString(),
      result: null,
      error: null,
    };
    tasks.unshift(task);
    return { ...task };
  }
  for (const task of tasks.filter((t) => t.status !== "completed")) {
    task.status =
      Date.now() - Date.parse(task.created_at) > 10000
        ? "completed"
        : "running";
    if (task.status === "completed") {
      const mid = new Date(
        (Date.parse(task.start_time) + Date.parse(task.end_time)) / 2,
      ).toISOString();
      task.result = {
        ...result,
        stages: [
          { ...result.stages[0], start_time: task.start_time, end_time: mid },
          { ...result.stages[1], start_time: mid, end_time: task.end_time },
        ],
        turning_points: [{ ...result.turning_points[0], time: mid }],
      };
    }
  }
  if (path === "/analysis") return tasks.map((t) => ({ ...t }));
  if (path.startsWith("/analysis/")) {
    const task = tasks.find((t) => t.id === path.split("/").pop());
    if (!task) throw new Error("任务不存在");
    return { ...task };
  }
  if (path === "/cases" && method === "post")
    return { id: `case-${Date.now()}`, ...input };
  if (path === "/cases/search")
    return [
      {
        id: "case-demo",
        symbol: "BTC-USDT-SWAP",
        title: "历史突破拉升案例",
        similarity: 0.91,
        outcome: "success",
        analysis: result,
        container_id: null,
      },
    ] satisfies Case[];
  if (path === "/opportunities")
    return opportunities.filter(
      (o) => o.confidence >= Number(input?.min_confidence || 0),
    );
  if (path.startsWith("/opportunities/"))
    return opportunities.find(
      (o) => o.symbol === decodeURIComponent(path.split("/").pop()!),
    );
  if (/^\/features\/[^/]+\/rolling$/.test(path)) {
    const symbol = decodeURIComponent(path.split('/')[2]);
    const points = await mockRequest('get', '/features/cross-section', { windows: '15m,1h,6h,24h,72h', time: input?.start }) as Record<string,string|number|boolean|null>[];
    const row: Record<string,string|number|boolean|null> = { ...(points.find(row => row.symbol === symbol) ?? points[0]), symbol };
    for (const [w,n] of [['24h',1440],['72h',4320]] as const) {
      row[`trade_status_${w}`]='VALID'; row[`liq_status_${w}`]='VALID';
      row[`trade_valid_minutes_${w}`]=n; row[`liq_valid_minutes_${w}`]=n;
      for (const field of ['volume_usd','delta_usd','buy_volume_usd','sell_volume_usd','long_liq_usd','short_liq_usd']) row[`${field}_${w}`]=n*1931;
    }
    row.funding_percentile_7d_status=symbol==='ETH-USDT-SWAP'?'INSUFFICIENT_HISTORY':'VALID';
    row.funding_percentile_7d=symbol==='ETH-USDT-SWAP'?null:84.6;
    return [row];
  }
  if (path === "/features/cross-section") {
    const windows = String(input?.windows || '1h,24h').split(',');
    const endpointStatuses = ['VALID','VALID','VALID','ENDPOINT_MISSING','ENDPOINT_STALE','ENDPOINT_INVALID','ZERO_BASE','VALID','VALID','VALID','VALID','VALID'];
    return ['BTC','ETH','SOL','DOGE','AVAX','XRP','LINK','SUI','APT','ARB','OP','TON'].map((base, i) => {
      const row: Record<string, string | number | boolean | null> = {
        symbol: `${base}-USDT-SWAP`, time: String(input?.time || new Date(Math.floor(Date.now()/60000)*60000).toISOString()), is_final: i !== 2,
      };
      for (const w of windows) {
        const n = ({'15m':15,'1h':60,'6h':360,'24h':1440,'72h':4320} as Record<string,number>)[w];
        if (!n) continue;
        for (const [j, field] of ['price_change_pct','oi_change_pct','bid_depth_10bps_change_pct','ask_depth_10bps_change_pct'].entries()) {
          const status = endpointStatuses[(i+j)%endpointStatuses.length];
          row[`${field}_${w}_status`] = status;
          row[`${field}_${w}`] = status === 'VALID' ? i === 0 ? 0 : (i % 3 === 0 ? -1 : 1) * (1.21+i*.37+j*.14) * Math.sqrt(n/60) : null;
        }
        if (n<=360) {
          for (const [group, fields] of [['trade',['volume_usd','delta_usd','buy_volume_usd','sell_volume_usd']],['liq',['long_liq_usd','short_liq_usd']]] as const) {
            const status = i === 3 ? 'INCOMPLETE' : i === 4 ? 'MISSING' : 'VALID';
            row[`${group}_status_${w}`] = status;
            row[`${group}_valid_minutes_${w}`] = status === 'VALID' ? n : status === 'MISSING' ? 0 : Math.floor(n*.78);
            for (const field of fields) row[`${field}_${w}`] = status !== 'VALID' ? null : i === 0 ? 0 : (field === 'delta_usd' && i%2 ? -1 : 1) * (i+1)*n*(group==='trade'?1931:37);
          }
        }
      }
      if (windows.includes('24h')) {
        const status=endpointStatuses[i];
        row.oi_acceleration_24h_status=status;
        row.oi_acceleration_24h=status==='VALID' ? i===0?0:(i%2?-1:1)*(1.8+i*.31) : null;
      }
      if (i===11) for (const w of windows) { delete row[`ask_depth_10bps_change_pct_${w}`]; delete row[`ask_depth_10bps_change_pct_${w}_status`]; }
      return row;
    });
  }
  if (path.startsWith("/features/"))
    return [
      {
        time: time(),
        symbol: String(input?.symbol || path.split("/").pop()),
        price_change_pct: 5.2,
        oi_change_pct: 8.1,
        obi: 0.3,
        quality: 0.92,
      },
    ];
  if (path === "/demo/candles")
    return Array.from({ length: 240 }, (_, i) => ({
      time: new Date(now - (240 - i) * 60000).toISOString(),
      symbol: input?.symbol,
      exchange: "OKX",
      interval: "1m",
      open: 65000 + i * 10,
      close: 65010 + i * 10,
      high: 65020 + i * 10,
      low: 64990 + i * 10,
      volume: 100 + i,
    }));
  throw new Error(`Mock endpoint missing: ${path}`);
}
