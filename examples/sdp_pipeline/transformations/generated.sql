-- Generated data only. Use the guarded runner to give every object a unique name.
CREATE MATERIALIZED VIEW dbo.sdp_example_seed AS
SELECT * FROM VALUES (1, 'coffee', 2), (2, 'tea', 3) AS t(id, label, quantity);

-- This is an SDP streaming table, not a Fabric Kafka streaming table.
CREATE STREAMING TABLE dbo.sdp_example_copy AS
SELECT id, label, quantity FROM STREAM(dbo.sdp_example_seed);
