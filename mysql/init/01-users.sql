-- Runs once per node at first boot. Not written to the binlog, so no errant GTIDs.
SET sql_log_bin = 0;
SET GLOBAL super_read_only = OFF;
CREATE USER 'repl'@'%'     IDENTIFIED WITH mysql_native_password BY 'replpw';
GRANT REPLICATION SLAVE ON *.* TO 'repl'@'%';
CREATE USER 'monitor'@'%'  IDENTIFIED WITH mysql_native_password BY 'monitorpw';
GRANT USAGE, REPLICATION CLIENT ON *.* TO 'monitor'@'%';
CREATE USER 'exporter'@'%' IDENTIFIED WITH mysql_native_password BY 'exporterpw' WITH MAX_USER_CONNECTIONS 3;
GRANT PROCESS, REPLICATION CLIENT, SELECT ON *.* TO 'exporter'@'%';
CREATE USER 'app'@'%'      IDENTIFIED WITH mysql_native_password BY 'apppw';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP ON lab.* TO 'app'@'%';
CREATE USER 'backup'@'%'   IDENTIFIED WITH mysql_native_password BY 'backuppw';
GRANT BACKUP_ADMIN, RELOAD, PROCESS, LOCK TABLES, REPLICATION CLIENT, SELECT ON *.* TO 'backup'@'%';
GRANT SELECT ON performance_schema.log_status TO 'backup'@'%';
GRANT SELECT ON performance_schema.keyring_component_status TO 'backup'@'%';
INSTALL PLUGIN rpl_semi_sync_source  SONAME 'semisync_source.so';
INSTALL PLUGIN rpl_semi_sync_replica SONAME 'semisync_replica.so';
SET sql_log_bin = 1;
-- Every node boots read-only from now on (persisted in mysqld-auto.cnf).
-- Only the node we promote is made writable, with SET GLOBAL (not persisted),
-- so a crashed old source that restarts comes back read-only: simple fencing.
SET PERSIST super_read_only = ON;
