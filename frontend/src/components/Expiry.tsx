import {useEffect,useState} from 'react';
export function remaining(expiresAt:string, now=Date.now()) {
  const seconds = Math.ceil((Date.parse(expiresAt)-now)/1000);
  if (!Number.isFinite(seconds) || seconds <= 0) return '已过期';
  return `${Math.floor(seconds/60)}:${String(seconds%60).padStart(2,'0')}`;
}
export default function Expiry({expiresAt}:{expiresAt:string}) {
  const [now,setNow]=useState(Date.now());
  useEffect(()=>{const timer=window.setInterval(()=>setNow(Date.now()),1000);return()=>clearInterval(timer);},[]);
  return <span className="numeric">{remaining(expiresAt,now)}</span>;
}
