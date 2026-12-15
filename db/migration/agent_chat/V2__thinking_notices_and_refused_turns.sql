-- messages gains two kinds of row and a mark. A thinking row holds a thinking
-- block of a model answer (its text and the model provider's opaque
-- signature), sent back to the provider unchanged and never shown to the
-- person. A notice row holds a line continuo writes for the person (its code
-- and text), shown and kept and never sent to the model. refused marks a row of
-- a turn a Model refusal ended: still shown, left out of every later request to
-- the model.
ALTER TABLE messages DROP CONSTRAINT messages_role_check;
ALTER TABLE messages ADD CONSTRAINT messages_role_check
    CHECK (role IN ('user','assistant','tool_call','tool_result','thinking','notice'));
ALTER TABLE messages ADD COLUMN refused BOOLEAN NOT NULL DEFAULT false;

COMMENT ON COLUMN messages.role IS 'who or what wrote the row: user, assistant, tool_call, tool_result, thinking (a thinking block of a model answer) or notice (a line continuo writes for the person)';
COMMENT ON COLUMN messages.refused IS 'true for a row of a turn a Model refusal ended: shown to the person, left out of every later request to the model';
