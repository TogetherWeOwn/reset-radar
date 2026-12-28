ALTER TABLE sources ADD COLUMN etag TEXT;
ALTER TABLE sources ADD COLUMN check_again_after INTEGER;
INSERT INTO sources(name, check_again_after) VALUES ('index', 900);
