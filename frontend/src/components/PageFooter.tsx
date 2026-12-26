import type { usePages } from '../hooks/usePages';
import ErrorBanner from './ErrorBanner';
import Skeleton from './Skeleton';

export default function PageFooter({ page, noun }: { page: ReturnType<typeof usePages>; noun: string }) {
  const count = page.rows.length;
  return <>
    {page.error && <ErrorBanner message={page.error} onRetry={page.next} />}
    {page.loading && !count && <Skeleton rows={3} />}
    {count > 0 && <div className="table-foot">
      <span>{count.toLocaleString()} {noun}{count === 1 ? '' : 's'} shown</span>
      {!page.error && (page.more || page.loading
        ? <button className="btn" type="button" onClick={page.next} disabled={page.loading}>{page.loading ? 'Loading…' : 'Load older'}</button>
        : <span className="muted">That is everything in this window.</span>)}
    </div>}
  </>;
}
