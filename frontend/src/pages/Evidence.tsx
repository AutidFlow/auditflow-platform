import { useState } from 'react';
import type { EventContext } from '../api/types';
import { formatDateTime } from '../util/format';

type EvidenceReference = Pick<EventContext, 'evidenceKey' | 'evidenceSha256'>;

export default function Evidence({ context, reference = context }: {
  context?: EventContext | null;
  reference?: EvidenceReference | null;
}) {
  return <>
    {context && <EventFields context={context} />}
    {reference?.evidenceKey && <EvidenceFile key={reference.evidenceSha256} {...reference} />}
  </>;
}

function EventFields({ context }: { context: EventContext }) {
  const { sourceId, tags, recordedAt, query, location, ipAddress, userAgent } = context;
  const reason = tags?.['risk.reason'];
  const otherTags = Object.entries(tags ?? {}).filter(([key]) => key !== 'risk.reason');
  return <>
    {reason && <p className="delivery-warning"><strong>Risk assessment</strong> {reason}</p>}
    <dl className="details">
      <dt>Source ID</dt>
      <dd>{sourceId ? <code>{sourceId}</code> : 'Not recorded'}</dd>
      {recordedAt && <><dt>Recorded</dt><dd>{formatDateTime(recordedAt)}</dd></>}
      {ipAddress && <><dt>IP address</dt><dd><code>{ipAddress}</code></dd></>}
      {location && <><dt>Location</dt><dd>{location}</dd></>}
      {userAgent && <><dt>User agent</dt><dd>{userAgent}</dd></>}
      {otherTags.map(([key, value]) => <div className="context-tag" key={key}><dt>{key}</dt><dd>{value}</dd></div>)}
    </dl>
    {query && <details><summary>Recorded query</summary><pre>{query}</pre></details>}
  </>;
}

function EvidenceFile({ evidenceKey, evidenceSha256 }: EvidenceReference) {
  const [result, setResult] = useState('');
  return (
    <details>
      <summary>Evidence file</summary>
      <p><code>{evidenceKey}</code></p>
      {evidenceSha256 && <>
        <p>The filename contains the SHA-256 digest of the entire JSONL file. For this event, compare the digest below with the SHA-256 of its original line, excluding the line break.</p>
        <p><code>{evidenceSha256}</code></p>
        <button type="button" className="btn" onClick={async () => {
          try {
            await navigator.clipboard.writeText(evidenceSha256);
            setResult('Copied');
          } catch { setResult('Select the digest above to copy it manually.'); }
        }}>Copy digest</button> <span role="status">{result}</span>
      </>}
    </details>
  );
}
