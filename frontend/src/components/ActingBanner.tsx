import { useToast } from './Toast';
import { useAuth } from '../auth/AuthContext';

/** Operators only: a loud reminder that every number on screen is another customer's. */
export default function ActingBanner() {
  const { me, actAs } = useAuth();
  const { notify } = useToast();
  if (!me?.actingAs) return null;

  async function switchBack() {
    try {
      await actAs(null);
    } catch {
      notify('Could not switch back. Check your connection and retry.', 'error');
    }
  }
  return (
    <div className="banner banner-acting" role="status">
      <span>
        Viewing <strong>{me.actingAsName ?? me.actingAs}</strong> as an operator. Read-only access.
      </span>
      <button type="button" className="btn btn-ghost" onClick={switchBack}>
        Back to my view
      </button>
    </div>
  );
}
