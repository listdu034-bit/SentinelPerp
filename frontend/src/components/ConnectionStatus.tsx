import { useEffect, useState } from "react";
import { useMarket } from "../market";

export default function ConnectionStatus({ showClock = true }: { showClock?: boolean }) {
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
    <>
      <span className={`connection ${live ? "live" : "stale"}`} role="status">
        <i aria-hidden="true" />{label}{age !== null && ` · ${age} 秒前`}
      </span>
      {showClock && <time className="local-clock">
        {new Date(now).toLocaleTimeString("zh-CN", { hour12: false })} 本地
      </time>}
    </>
  );
}
