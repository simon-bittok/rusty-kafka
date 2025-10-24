-- Add up migration script here
CREATE TABLE IF NOT EXISTS messages (
  id SERIAL PRIMARY KEY,
  name VARCHAR(255) NOT NULL,
  message VARCHAR NOT NULL,
  updated_at DATE NOT NULL DEFAULT now()
);
