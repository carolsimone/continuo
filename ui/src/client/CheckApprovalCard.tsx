import { useState } from 'react';
import { CheckApprovalDTO, FixDTO } from './types';
import DiffView from './DiffView';
import { answerCheckApproval } from './remediation-api';
import { fixNodeIds, fixStatusForNode } from './release-helpers';
import { useCurrentUser } from './auth/AuthContext';

// answeredText says what a person chose for a fix whose answer agent-remediation
// has not acted on yet, so the card does not offer the buttons again.
function answeredText(approval: CheckApprovalDTO): string {
  const who = approval.answered_by?.trim() || 'A person';
  return approval.answer === 'CHECK_APPROVAL_ANSWER_REJECT'
    ? `${who} chose Reject. The nodes go to their owners in a moment.`
    : `${who} chose Run the check. The release check starts in a moment.`;
}

// CheckApprovalCard shows a fix whose drafts wait for a person to approve
// their release check before it runs (the install's check approval,
// agentRemediation.approveBeforeCheck): the nodes its drafts fix (those whose
// outcome awaits the answer, not the nodes the try already handed over), each
// edit's diff, the rationale, and two buttons. Run the check lets the release check run the
// drafts; Reject ends the remediation and hands the nodes over. Only an
// operator answers; a viewer sees the draft without the buttons. readFixesAgain
// runs once agent-remediation answered, so the page reads the fixes again: after
// a recorded answer to follow what agent-remediation does with it, and after a
// refusal because the fix moved on, for example when another person answered
// it first.
export default function CheckApprovalCard({ fix, readFixesAgain }: { fix: FixDTO; readFixesAgain: () => void }) {
  const isOperator = useCurrentUser()?.role === 'operator';
  const [sending, setSending] = useState(false);
  const [error, setError] = useState<string | null>(null);
  // recorded is the answer agent-remediation returned for this card's request,
  // shown until the page reads the fixes again, so the buttons do not come
  // back in between and invite a second answer.
  const [recorded, setRecorded] = useState<CheckApprovalDTO | null>(null);
  const approval = fix.check_approval ?? recorded;

  const answer = async (choice: 'run' | 'reject') => {
    setSending(true);
    setError(null);
    try {
      const answered = await answerCheckApproval(fix.id, choice);
      setRecorded(answered?.check_approval ?? null);
    } catch (e: any) {
      setError(e.message);
    } finally {
      readFixesAgain();
      setSending(false);
    }
  };

  return (
    <div className="detail-card check-approval">
      <div className="section-header">
        <div className="section-header__main">
          <span className="section-header__title">Approve the release check of this fix</span>
        </div>
        <div className="section-header__sub">
          {fixNodeIds(fix).filter(n => fixStatusForNode(fix, n) === 'awaiting_approval').join(', ')} · confidence {fix.confidence}
        </div>
      </div>
      <div className="detail-card__body">
        <p className="check-approval__lead">
          No person has read these edits yet. Their release check runs them in your cluster only after you approve it.
        </p>
        {(fix.edits ?? []).map((edit, index) => (
          <div className="detail-card__row" key={edit.path}>
            <span className="detail-card__edit-path">{edit.path}</span>{' '}
            {edit.diff_uri && <DiffView uri={edit.diff_uri} defaultOpen={index === 0} />}
          </div>
        ))}
        <pre className="detail-card__rationale">{fix.rationale}</pre>
        {approval ? (
          <div className="info-strip info-strip--neutral detail-card__row">
            <span className="info-strip__icon">ⓘ</span>{answeredText(approval)}
          </div>
        ) : isOperator ? (
          <div className="check-approval__actions">
            <button type="button" className="btn btn--cta" disabled={sending} onClick={() => answer('run')}>
              Run the check
            </button>
            <button type="button" className="btn btn--secondary" disabled={sending} onClick={() => answer('reject')}>
              Reject
            </button>
          </div>
        ) : (
          <p className="check-approval__lead">An operator answers this.</p>
        )}
        {error && (
          <div className="info-strip info-strip--error detail-card__row" role="alert">
            <span className="info-strip__icon">⚠</span>{error}
          </div>
        )}
      </div>
    </div>
  );
}
