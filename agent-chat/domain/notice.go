package domain

// NoticeCode names why continuo wrote a notice into a thread.
type NoticeCode string

const (
	// NoticeModelRefusal follows a Model refusal: the model provider declined
	// to answer the turn's request for its own safety reasons.
	NoticeModelRefusal NoticeCode = "model_refusal"
	// NoticeCutOff follows an answer that reached its length limit.
	NoticeCutOff NoticeCode = "cut_off"
)

// noticeTexts are the texts the person reads, by code.
var noticeTexts = map[NoticeCode]string{
	NoticeModelRefusal: "**Model refusal:** the model provider declined to answer this request for its own safety reasons. Rephrase the request, or ask an operator.",
	NoticeCutOff:       "**Cut off:** the answer above reached its length limit and stops there. Ask for the rest, or for a shorter answer.",
}

// NewNotice returns the notice of code, with the text the person reads.
func NewNotice(code NoticeCode) NoticeContent {
	return NoticeContent{Code: code, Text: noticeTexts[code]}
}
