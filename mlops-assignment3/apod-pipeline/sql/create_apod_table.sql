CREATE TABLE IF NOT EXISTS apod (
  id SERIAL PRIMARY KEY,
  apod_date DATE UNIQUE,
  title TEXT,
  url TEXT,
  explanation TEXT,
  media_type TEXT,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
