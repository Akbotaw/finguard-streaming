
ALTER TABLE customers ADD PRIMARY KEY (customer_id);

ALTER TABLE customers REPLICA IDENTITY FULL;

CREATE PUBLICATION finguard_pub FOR TABLE customers;

SHOW wal_level;                                       
SELECT * FROM pg_publication_tables;                   
SELECT slot_name, active, confirmed_flush_lsn
FROM pg_replication_slots;                          
