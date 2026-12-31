-- Activity text is presentation-only. Intern exact wording without changing
-- reference dates, financial evidence, origin identities or exported content.
CREATE TABLE sim_activity_text(
  code INTEGER PRIMARY KEY,
  text TEXT NOT NULL UNIQUE
);
CREATE TRIGGER sim_activity_text_no_update BEFORE UPDATE ON sim_activity_text
BEGIN SELECT RAISE(ABORT,'saved activity text is immutable'); END;
CREATE TRIGGER sim_activity_text_no_delete BEFORE DELETE ON sim_activity_text
BEGIN SELECT RAISE(ABORT,'saved activity text is immutable'); END;

ALTER TABLE sim_activity ADD COLUMN message_code INTEGER REFERENCES sim_activity_text(code);
ALTER TABLE sim_activity ADD COLUMN reason_code INTEGER REFERENCES sim_activity_text(code);

INSERT INTO sim_activity_text(text)
SELECT json_extract(body,'$.message') FROM sim_activity WHERE json_type(body,'$.message')='text'
UNION
SELECT json_extract(body,'$.reason') FROM sim_activity WHERE json_type(body,'$.reason')='text';

UPDATE sim_activity
SET message_code=(SELECT code FROM sim_activity_text WHERE text=json_extract(sim_activity.body,'$.message')),
    body=json_remove(body,'$.message')
WHERE json_type(body,'$.message')='text';

UPDATE sim_activity
SET reason_code=(SELECT code FROM sim_activity_text WHERE text=json_extract(sim_activity.body,'$.reason')),
    body=json_remove(body,'$.reason')
WHERE json_type(body,'$.reason')='text';
