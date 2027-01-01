import { useState, type ReactNode } from 'react';
import Dialog from './Dialog';

interface Props {
  title: string;
  confirmLabel: string;
  onConfirm: () => Promise<void> | void;
  onClose: () => void;
  children: ReactNode;
}

/** "Are you sure?" with the consequence spelled out and the dangerous button last. */
export default function ConfirmDialog({ title, confirmLabel, onConfirm, onClose, children }: Props) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');
  async function confirm() {
    setBusy(true);
    try {
      await onConfirm();
    } catch (e) {
      setError(e instanceof Error ? e.message : 'Could not complete the action. Try again.');
    } finally {
      setBusy(false);
    }
  }
  return (
    <Dialog title={title} onClose={() => { if (!busy) onClose(); }}>
      <div className="confirm-body">{children}</div>
      {error && <p className="error" role="alert">{error}</p>}
      <div className="actions">
        <button type="button" className="btn" onClick={onClose} disabled={busy} autoFocus>
          Cancel
        </button>
        <button type="button" className="btn btn-danger" onClick={confirm} disabled={busy}>
          {confirmLabel}
        </button>
      </div>
    </Dialog>
  );
}
