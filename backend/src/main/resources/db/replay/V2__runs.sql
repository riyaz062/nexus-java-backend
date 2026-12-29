CREATE TABLE simulation(id uuid PRIMARY KEY, actor text NOT NULL, result jsonb NOT NULL,
 created timestamptz DEFAULT now());
