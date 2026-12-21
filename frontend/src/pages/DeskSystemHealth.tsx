import { useState, useSyncExternalStore } from 'react';
import * as Dialog from '@radix-ui/react-dialog';
import * as Popover from '@radix-ui/react-popover';
import { usePipelineStatus, useQualityOverview } from '../api';
import { clockTime } from '../format';
import {
  expectedWindowRows,
  finalLag,
  healthCell,
  lagLevel,
  missingRows,
  pipelineNumber as n,
  pipelineSources,
  pipelineVerdict,
  sourceNonValid,
  type HealthLevel,
  type PipelineStatus,
  type SourceKey,
} from '../signal/pipeline';
import {
  BINANCE_INTEGRITY_STALE_MS,
  checkTitle,
  qualityVerdict,
  queueWait,
  queueWaitText,
  type EventGroup,
  type QualityOverview,
} from '../signal/quality';

export type CombinedHealthLevel = HealthLevel | 'unknown';

export const combinedHealthWords: Record<CombinedHealthLevel, string> = {
  ok: '正常',
  warn: '注意',
  bad: '异常',
  unknown: '未知',
};

const LEVEL_RANK: Record<CombinedHealthLevel, number> = {
  ok: 0,
  unknown: 1,
  warn: 2,
  bad: 3,
};

export interface CombinedHealthSummary {
  level: CombinedHealthLevel;
  word: string;
  firstReason: string;
  fullReason: string;
}

export function combineHealthVerdicts(
  pipeline: PipelineStatus | undefined,
  quality: QualityOverview | undefined,
  nowMs: number,
  options?: { pipelineError?: boolean; qualityError?: boolean; loading?: boolean },
): CombinedHealthSummary {
  if (!pipeline && !quality) {
    const reason = options?.pipelineError || options?.qualityError
      ? '状态暂不可用'
      : options?.loading
        ? '加载中…'
        : '状态暂不可用';
    return { level: 'unknown', word: combinedHealthWords.unknown, firstReason: reason, fullReason: reason };
  }

  if (pipeline?.venue === 'binance') {
    const p = pipelineVerdict(pipeline, nowMs);
    let qLevel: CombinedHealthLevel = 'ok';
    const qReasons: string[] = [];
    const latestIntegrity = quality?.integrity.latest ?? quality?.integrity.runs?.[0] ?? null;
    if (latestIntegrity) {
      const failKeys = Object.keys(latestIntegrity.failures);
      const errKeys = Object.keys(latestIntegrity.errors);
      if (nowMs - Date.parse(latestIntegrity.time) > BINANCE_INTEGRITY_STALE_MS) {
        qLevel = 'bad';
        qReasons.push('体检已停');
      } else if (failKeys.length > 0) {
        qLevel = 'warn';
        qReasons.push(failKeys.map(k => checkTitle(k, 'binance')).join('、'));
      } else if (errKeys.length > 0) {
        qLevel = 'warn';
        qReasons.push(`${errKeys.map(k => checkTitle(k, 'binance')).join('、')}检查超时`);
      }
    }
    if (quality?.degraded) {
      if (LEVEL_RANK[qLevel] < LEVEL_RANK.warn) qLevel = 'warn';
      qReasons.push('部分统计超时');
    }
    const level: CombinedHealthLevel =
      LEVEL_RANK[qLevel] > LEVEL_RANK[p.level] ? qLevel : p.level;
    const ordered =
      LEVEL_RANK[qLevel] > LEVEL_RANK[p.level]
        ? [...qReasons, ...p.reasons]
        : [...p.reasons, ...qReasons];
    const unique = Array.from(new Set(ordered.filter(Boolean)));
    const firstReason = unique[0] ?? '';
    return {
      level,
      word: combinedHealthWords[level],
      firstReason,
      fullReason: unique.join('；'),
    };
  }

  const p = pipeline ? pipelineVerdict(pipeline, nowMs) : null;
  const q = quality ? qualityVerdict(quality, nowMs) : null;

  const pLevel: CombinedHealthLevel = p ? p.level : 'unknown';
  const qLevel: CombinedHealthLevel = q ? q.level : 'unknown';
  const pReasons = p ? p.reasons : [options?.pipelineError ? '数据管线暂不可用' : '数据管线加载中…'];
  const qReasons = q ? q.reasons : [options?.qualityError ? '数据质量暂不可用' : '数据质量加载中…'];

  let level: CombinedHealthLevel;
  let ordered: string[];
  if (LEVEL_RANK[qLevel] > LEVEL_RANK[pLevel]) {
    level = qLevel;
    ordered = [...qReasons, ...pReasons];
  } else {
    level = pLevel;
    ordered = [...pReasons, ...qReasons];
  }
  const unique = Array.from(new Set(ordered.filter(Boolean)));
  const firstReason = unique[0] ?? '';
  return {
    level,
    word: combinedHealthWords[level],
    firstReason,
    fullReason: unique.join('；'),
  };
}

export function sourceDotLevel(
  pipeline: PipelineStatus | undefined,
  key: SourceKey,
): CombinedHealthLevel {
  if (!pipeline?.sources || pipeline.window_rows == null) return 'unknown';
  const dist = pipeline.sources[key];
  if (!dist) return pipeline.venue === 'binance' && key === 'tls' ? 'ok' : 'unknown';
  const critical = ['MISSING', 'INVALID', 'UNKNOWN'].reduce(
    (sum, status) => sum + (dist[status] ?? 0),
    0,
  );
  if (pipeline.window_rows > 0 && critical / pipeline.window_rows >= 0.05) return 'bad';
  if ((sourceNonValid(key, dist) ?? 0) > 0) return 'warn';
  return 'ok';
}

export function summarizeEventsBySeverity(groups: EventGroup[] | null | undefined): {
  text: string;
  level: CombinedHealthLevel;
} {
  if (!groups) return { text: '—', level: 'unknown' };
  let error = 0;
  let warn = 0;
  let info = 0;
  for (const g of groups) {
    const sev = (g.severity || '').toLowerCase();
    const count = Number.isFinite(g.count) ? g.count : 0;
    if (sev === 'error' || sev === 'critical') error += count;
    else if (sev === 'warning' || sev === 'warn') warn += count;
    else info += count;
  }
  if (error === 0 && warn === 0 && info === 0) {
    return { text: '0', level: 'ok' };
  }
  const parts: string[] = [];
  if (error > 0) parts.push(`错误 ${n(error)}`);
  if (warn > 0) parts.push(`警告 ${n(warn)}`);
  if (info > 0) parts.push(`提示 ${n(info)}`);
  return {
    text: parts.join(' · '),
    level: error > 0 ? 'bad' : warn > 0 ? 'warn' : 'ok',
  };
}

function localHm(iso: string | null | undefined): string {
  if (!iso) return '—';
  const full = clockTime(iso);
  return full === '—' ? '—' : full.slice(0, 5);
}

const subscribeNarrow = (listener: () => void) => {
  if (typeof window === 'undefined' || typeof window.matchMedia !== 'function') return () => {};
  const media = window.matchMedia('(max-width: 640px)');
  media.addEventListener?.('change', listener);
  return () => media.removeEventListener?.('change', listener);
};

const getNarrow = () =>
  typeof window !== 'undefined' && typeof window.matchMedia === 'function'
    ? window.matchMedia('(max-width: 640px)').matches
    : false;

function HealthRow({
  label,
  value,
  level,
  title,
  sub,
}: {
  label: string;
  value: string;
  level: CombinedHealthLevel;
  title?: string;
  sub?: string;
}) {
  return (
    <div className="dn-health-row" title={title}>
      <div className="dn-health-row-main">
        <span className="dn-health-row-label">{label}</span>
        <span className="dn-health-row-right">
          <span className="dn-health-row-val">{value}</span>
          <span
            className={`dn-health-dot is-${level}`}
            aria-label={combinedHealthWords[level]}
            title={combinedHealthWords[level]}
          />
        </span>
      </div>
      {sub && <div className="dn-health-row-sub">{sub}</div>}
    </div>
  );
}

function HealthDetailsBody({
  pipeline,
  quality,
  nowMs,
  onClose,
  showClose,
}: {
  pipeline: PipelineStatus | undefined;
  quality: QualityOverview | undefined;
  nowMs: number;
  onClose?: () => void;
  showClose?: boolean;
}) {
  const isBinance = pipeline?.venue === 'binance';
  const lag = pipeline ? finalLag(pipeline, nowMs) : null;
  const lagLvl: CombinedHealthLevel = pipeline ? lagLevel(lag) : 'unknown';
  const expected = pipeline ? expectedWindowRows(pipeline) : null;
  const missing = pipeline ? missingRows(expected, pipeline.window_rows) : null;
  const rowsCell = healthCell(missing, expected);
  const rowsLvl: CombinedHealthLevel =
    rowsCell === 'clean' ? 'ok' : rowsCell === 'bad' ? 'bad' : rowsCell === 'warn' ? 'warn' : 'unknown';
  const rowsText = missing === 0 ? '齐全' : missing != null ? `缺 ${n(missing)} 行` : '—';

  const provLvl: CombinedHealthLevel = pipeline?.provisional_rows != null ? 'ok' : 'unknown';
  const qualLvl: CombinedHealthLevel =
    pipeline?.quality_avg == null
      ? 'unknown'
      : pipeline.quality_avg >= 1
        ? 'ok'
        : pipeline.quality_avg >= 0.95
          ? 'warn'
          : 'bad';

  const write = pipeline?.collector?.write;
  const writeLvl: CombinedHealthLevel =
    write?.paused == null
      ? 'unknown'
      : write.paused
        ? 'bad'
        : (write.pause_count ?? 0) > 0
          ? 'warn'
          : 'ok';
  const writeText = write
    ? `队列 ${n(write.queue_size)}/${n(write.queue_capacity)} · 暂停 ${n(write.pause_count)} 次`
    : '—';

  const latestIntegrity = quality?.integrity.latest ?? quality?.integrity.runs?.[0] ?? null;
  const failKeys = latestIntegrity ? Object.keys(latestIntegrity.failures) : [];
  const errKeys = latestIntegrity ? Object.keys(latestIntegrity.errors) : [];
  let integrityText = '—';
  let integritySub: string | undefined;
  let integrityLvl: CombinedHealthLevel = 'unknown';
  if (quality) {
    if (isBinance) {
      if (!latestIntegrity) {
        integrityText = '等待首次检查';
        integrityLvl = 'unknown';
      } else {
        const hm = localHm(latestIntegrity.time);
        if (nowMs - Date.parse(latestIntegrity.time) > BINANCE_INTEGRITY_STALE_MS) {
          integrityText = '体检已停';
          integritySub = `最近一次 ${hm}`;
          integrityLvl = 'bad';
        } else if (failKeys.length > 0) {
          integrityText = `${hm} · ${failKeys.length} 项异常`;
          integritySub = failKeys.map(k => checkTitle(k, 'binance')).join('、');
          integrityLvl = 'bad';
        } else if (errKeys.length > 0) {
          integrityText = `${hm} · ${errKeys.length} 项超时`;
          integritySub = errKeys.map(k => checkTitle(k, 'binance')).join('、');
          integrityLvl = 'warn';
        } else {
          integrityText = `${hm} · 通过`;
          integrityLvl = 'ok';
        }
      }
    } else if (!latestIntegrity) {
      integrityText = '暂无记录';
      integrityLvl = quality.integrity.runs === null ? 'unknown' : 'warn';
    } else {
      const hm = localHm(latestIntegrity.time);
      if (failKeys.length > 0) {
        integrityText = `${hm} · ${failKeys.length} 项异常`;
        integritySub = failKeys.map(k => checkTitle(k)).join('、');
        integrityLvl = 'bad';
      } else if (errKeys.length > 0) {
        integrityText = `${hm} · ${errKeys.length} 项超时`;
        integritySub = errKeys.map(k => checkTitle(k)).join('、');
        integrityLvl = 'warn';
      } else {
        integrityText = `${hm} · 通过`;
        integrityLvl = nowMs - Date.parse(latestIntegrity.time) > 20 * 60000 ? 'bad' : 'ok';
      }
    }
  }

  const queue = quality?.queue ?? null;
  const pendingTotal = queue
    ? queue.feature.minutes + queue.basis.rows + queue.cvd.rows + (queue.liquidation?.rows ?? 0)
    : null;
  const waitMin = queueWait(queue, nowMs);
  const queueLvl: CombinedHealthLevel =
    !queue
      ? (isBinance ? 'ok' : 'unknown')
      : waitMin != null && waitMin > 15
        ? 'bad'
        : (pendingTotal ?? 0) > 0
          ? 'warn'
          : 'ok';
  const queueText = queue
    ? `${n(pendingTotal)} · 最久 ${queueWaitText(waitMin)}`
    : isBinance
      ? '币安模式直算'
      : '—';

  const eventsSummary = summarizeEventsBySeverity(quality?.events?.groups);
  const snapshotIso = pipeline?.time ?? quality?.time;
  const snapshotClock = snapshotIso ? clockTime(snapshotIso) : '—';

  return (
    <div className="dn-health-body">
      {showClose && (
        <div className="dn-health-sheet-head">
          <span className="dn-health-sheet-title">系统健康</span>
          <button
            type="button"
            className="dn-health-close"
            aria-label="关闭系统健康"
            onClick={onClose}
          >
            ×
          </button>
        </div>
      )}
      <section className="dn-health-section" aria-label="数据管线">
        <h3 className="dn-health-sec-title">数据管线</h3>
        <HealthRow
          label="最新最终分钟"
          value={pipeline ? `${localHm(pipeline.latest_final_minute)} · 落后 ${n(lag, 1)} 分钟，预期约 7` : '—'}
          level={lagLvl}
        />
        <HealthRow
          label="最近 60 分钟行数"
          value={rowsText}
          level={rowsLvl}
          title={pipeline && expected != null ? `${n(pipeline.window_rows)} / ${n(expected)}` : undefined}
        />
        <HealthRow
          label="待定行"
          value={pipeline?.provisional_rows != null ? n(pipeline.provisional_rows) : '—'}
          level={provLvl}
        />
        <HealthRow
          label="平均质量分"
          value={pipeline?.quality_avg != null ? n(pipeline.quality_avg, 3) : '—'}
          level={qualLvl}
        />
        {(write != null || !isBinance) && (
          <HealthRow label="采集写入" value={writeText} level={writeLvl} />
        )}
        <div className="dn-health-row">
          <div className="dn-health-row-main">
            <span className="dn-health-row-label">数据源</span>
            <span className="dn-health-sources" aria-label="10 个数据源状态">
              {pipelineSources.map(src => {
                const lvl = sourceDotLevel(pipeline, src.key);
                return (
                  <span
                    key={src.key}
                    className={`dn-health-dot is-${lvl}`}
                    title={`${src.name}：${combinedHealthWords[lvl]}`}
                    aria-label={`${src.name} ${combinedHealthWords[lvl]}`}
                  />
                );
              })}
            </span>
          </div>
        </div>
      </section>

      <section className="dn-health-section" aria-label="数据质量">
        <h3 className="dn-health-sec-title">数据质量</h3>
        <HealthRow
          label="最近完整性检查"
          value={integrityText}
          level={integrityLvl}
          sub={integritySub}
        />
        <HealthRow label="重算队列" value={queueText} level={queueLvl} />
        <HealthRow
          label="最近 24 h 采集事件"
          value={eventsSummary.text}
          level={eventsSummary.level}
        />
      </section>

      <footer className="dn-health-foot">每 30 秒刷新 · 快照 {snapshotClock}</footer>
    </div>
  );
}

export default function DeskSystemHealth({ nowMs }: { nowMs: number }) {
  const pipelineQuery = usePipelineStatus();
  const qualityQuery = useQualityOverview();
  const narrow = useSyncExternalStore(subscribeNarrow, getNarrow, () => false);
  const [open, setOpen] = useState(false);

  const summary = combineHealthVerdicts(pipelineQuery.data, qualityQuery.data, nowMs, {
    pipelineError: pipelineQuery.isError,
    qualityError: qualityQuery.isError,
    loading: pipelineQuery.isPending || qualityQuery.isPending,
  });

  const trigger = (
    <button
      type="button"
      className={`dn-health-chip is-${summary.level}`}
      data-desk-health="chip"
      data-health-level={summary.level}
      aria-label={`系统 ${summary.word}`}
      aria-expanded={open}
      title={summary.fullReason || summary.word}
    >
      <span className="dn-counter-label">系统</span>
      <span className="dn-health-chip-val">
        <span className={`dn-health-dot is-${summary.level}`} aria-hidden="true" />
        <span className="dn-health-word">{summary.word}</span>
        {summary.firstReason && (
          <span className="dn-health-reason">{summary.firstReason}</span>
        )}
      </span>
    </button>
  );

  if (narrow) {
    return (
      <Dialog.Root open={open} onOpenChange={setOpen}>
        <Dialog.Trigger asChild>{trigger}</Dialog.Trigger>
        <Dialog.Portal>
          <Dialog.Overlay className="dn-health-overlay" />
          <Dialog.Content
            className="desk-neon dn-health-sheet"
            data-desk-health="sheet"
            aria-label="系统健康"
          >
            <Dialog.Title className="dn-sr-only">系统健康</Dialog.Title>
            <Dialog.Description className="dn-sr-only">数据管线与数据质量实时摘要</Dialog.Description>
            <HealthDetailsBody
              pipeline={pipelineQuery.data}
              quality={qualityQuery.data}
              nowMs={nowMs}
              showClose
              onClose={() => setOpen(false)}
            />
          </Dialog.Content>
        </Dialog.Portal>
      </Dialog.Root>
    );
  }

  return (
    <Popover.Root open={open} onOpenChange={setOpen}>
      <Popover.Trigger asChild>{trigger}</Popover.Trigger>
      <Popover.Portal>
        <Popover.Content
          className="desk-neon dn-health-popover"
          data-desk-health="popover"
          sideOffset={8}
          align="end"
          aria-label="系统健康"
        >
          <HealthDetailsBody
            pipeline={pipelineQuery.data}
            quality={qualityQuery.data}
            nowMs={nowMs}
          />
        </Popover.Content>
      </Popover.Portal>
    </Popover.Root>
  );
}
