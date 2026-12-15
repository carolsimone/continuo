package runner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/agent-remediation/domain/prompt"
	"github.com/carolsimone/continuo/agent-remediation/service/llmcache"
	"github.com/carolsimone/continuo/agent-remediation/service/ports"
	"github.com/carolsimone/continuo/agent-remediation/service/promptlog"
	"github.com/carolsimone/continuo/agent-remediation/service/runner/step"
)

// promptVersionLen is how many hex characters of the prompt's digest name its
// version.
const promptVersionLen = 12

// model is the handle a prompt step reaches the model through. Every call
// carries the cluster's idempotency key, so a step that runs again after a lost
// commit is answered by the response cache, and the failure it was built for,
// so the logged prompt names it. It sums what the calls report for the step's
// journal row, and keeps the last request and the answer it got, which the row's
// output stores for a later draft to revise. It reports each call the model
// itself answered to count, a fix, a Model refusal or an answer with neither
// (ports.AnswerError), and none that the response cache replayed. A Model
// refusal is kept as refusal, and the step is told ErrModelRefused.
type model struct {
	llm     ports.LLMProvider
	key     string
	failure promptlog.Failure
	count   func(answered ports.ProposeResult)
	refusal *ports.ProposeResult

	calls         int
	cached        int
	tokensIn      int
	tokensOut     int
	lastModel     string
	promptVersion string
	lastRequest   prompt.ProposeRequest
	lastAnswer    ports.ProposeResult
}

var _ step.Model = (*model)(nil)

// newModel builds the handle of one prompt step run: the remediation's try,
// cluster and draft name its idempotency key. count, which may be nil, is
// called with each answer the model gave, and with an AnswerError's model,
// tokens and stop reason as an answer.
func newModel(llm ports.LLMProvider, id uuid.UUID, try, cluster, draft int, failure promptlog.Failure, count func(answered ports.ProposeResult)) *model {
	return &model{
		llm:     llm,
		key:     fmt.Sprintf("remediation:%s:try:%d:cluster:%d:draft:%d", id, try, cluster, draft),
		failure: failure,
		count:   count,
	}
}

// Propose calls the model and records the call: its tokens are added up, its
// model id is kept as the last one, its request names the prompt version, and
// the request and the answer are kept as the last call. A call that fails is not
// recorded, but an AnswerError's tokens are added up and counted, since the
// model answered. A Model refusal is recorded like an answer and kept as the
// step's refusal, and returns ErrModelRefused.
func (m *model) Propose(ctx context.Context, req prompt.ProposeRequest) (ports.ProposeResult, error) {
	ctx = llmcache.ContextWithIdempotencyKey(ctx, m.key)
	ctx = promptlog.ContextWithFailure(ctx, m.failure)
	res, err := m.llm.Propose(ctx, req)
	if err != nil {
		var ae *ports.AnswerError
		if errors.As(err, &ae) {
			m.tokensIn += ae.Usage.Input
			m.tokensOut += ae.Usage.Output
			if m.count != nil {
				m.count(ports.ProposeResult{Model: ae.Model, Usage: ae.Usage, StopReason: ae.StopReason, RefusalCategory: ports.RefusalNone})
			}
		}
		return ports.ProposeResult{}, err
	}
	m.calls++
	if res.Cached {
		m.cached++
	} else if m.count != nil {
		m.count(res)
	}
	m.tokensIn += res.Usage.Input
	m.tokensOut += res.Usage.Output
	if res.Model != "" {
		m.lastModel = res.Model
	}
	m.promptVersion = promptVersion(req)
	m.lastRequest, m.lastAnswer = req, res
	if res.Refused() {
		m.refusal = &res
		return ports.ProposeResult{}, step.ErrModelRefused
	}
	return res, nil
}

// cacheHit reports whether the step called the model and every call was
// answered by the response cache.
func (m *model) cacheHit() bool {
	return m.calls > 0 && m.cached == m.calls
}

// promptVersion is the first characters of the sha256 of a request's system
// prompt followed by its tool name: two requests built from the same prompt
// template share it.
func promptVersion(req prompt.ProposeRequest) string {
	sum := sha256.Sum256([]byte(req.System + req.ToolName))
	return hex.EncodeToString(sum[:])[:promptVersionLen]
}
