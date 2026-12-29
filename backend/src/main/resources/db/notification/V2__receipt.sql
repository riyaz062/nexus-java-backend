CREATE TABLE receipt(oid uuid PRIMARY KEY, actor text NOT NULL, outcome text NOT NULL,
 created timestamptz DEFAULT clock_timestamp());
