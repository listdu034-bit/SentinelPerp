export interface RuleCondition {
  key: string; label: string; value: number | null; status: string;
  op: string; threshold: number | null; ok: boolean | null;
}
export const sourceNames: Record<string, string> = { trade: '成交', liq: '清算', book: '盘口', oi: '持仓', funding: '资金费率', basis: '基差', account_ls: '散户多空比（人数）', top_account_ls: '大户多空比（人数）', top_position_ls: '大户持仓比（金额）' };
