import { useEffect, useRef, useState } from "react";
import { useMarket } from "../market";
import { useSustainedFlag } from "./useSustainedFlag";

export default function ConnectionStatus({ showClock = true, compact = false }: { showClock?: boolean; compact?: boolean }) {
  const market = useMarket();
  const [now, setNow] = useState(Date.now());
  useEffect(() => {
    const timer = window.setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(timer);
  }, []);
  const age = market.lastMarketAt
    ? Math.max(0, Math.floor((now - market.lastMarketAt) / 1000)) : null;
  const disrupted = !market.connected || market.reconnecting;
  const sustained = useSustainedFlag(disrupted);
  const live = !disrupted && age !== null && age <= 60;
  const resting = live ? "实时" : "数据滞后";
  const previous = useRef(resting);
  if (!disrupted) previous.current = resting;
  const label = sustained ? "重连中" : previous.current;
  const shownLive = label === "实时";
  return (
    <div className="shell-heartbeat">
      <span className={`connection ${shownLive ? "live" : "stale"}`} role="status">
        <i aria-hidden="true" /><span className="connection-label">{label}</span>{!compact && age !== null && <span className="connection-age"> · {age} 秒前</span>}
      </span>
      {showClock && <time className="local-clock" aria-label="本地时间" dateTime={new Date(now).toISOString()}>
        {new Date(now).toLocaleTimeString("zh-CN", { hourCycle: "h23", hour: "2-digit", minute: "2-digit", second: "2-digit" })}
      </time>}
    </div>
  );
}
