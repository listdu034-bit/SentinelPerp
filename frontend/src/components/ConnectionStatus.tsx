import { useEffect, useState } from "react";
import { useMarket } from "../market";

export default function ConnectionStatus({ showClock = true, compact = false }: { showClock?: boolean; compact?: boolean }) {
  const market = useMarket();
  const [now, setNow] = useState(Date.now());
  useEffect(() => {
    const timer = window.setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(timer);
  }, []);
  const age = market.lastMarketAt
    ? Math.max(0, Math.floor((now - market.lastMarketAt) / 1000)) : null;
  const live = market.connected && !market.reconnecting && age !== null && age <= 60;
  const label = !market.connected || market.reconnecting
    ? "重连中" : live ? "实时" : "数据滞后";
  return (
    <div className="shell-heartbeat">
      <span className={`connection ${live ? "live" : "stale"}`} role="status">
        <i aria-hidden="true" /><span className="connection-label">{label}</span>{!compact && age !== null && <span className="connection-age"> · {age} 秒前</span>}
      </span>
      {showClock && <time className="local-clock" aria-label="本地时间" dateTime={new Date(now).toISOString()}>
        {new Date(now).toLocaleTimeString("zh-CN", { hourCycle: "h23", hour: "2-digit", minute: "2-digit", second: "2-digit" })}
      </time>}
    </div>
  );
}
