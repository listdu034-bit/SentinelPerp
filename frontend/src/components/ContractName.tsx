export default function ContractName({ symbol, compactOnMobile = false }: { symbol: string; compactOnMobile?: boolean }) {
  const suffix = "-USDT-SWAP";
  return (
    <span className={`contract${compactOnMobile ? ' compact-contract' : ''}`}>
      <b>{symbol.endsWith(suffix) ? symbol.slice(0, -suffix.length) : symbol}</b>
      {symbol.endsWith(suffix) && <i>{suffix}</i>}
    </span>
  );
}
