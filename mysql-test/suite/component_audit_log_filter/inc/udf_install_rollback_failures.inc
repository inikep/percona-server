# The two ways in which INSTALL COMPONENT fails after the component has
# registered its UDFs, for udf_install_rollback.test. Each must leave no UDF or
# system variable, and the AUDIT_ABORT_EXEMPT privilege as it was.

--echo # The initialization of the component fails after it has registered
--echo # the UDFs
SET SESSION debug = '+d,audit_log_filter_file_open_failure';
--error ER_COMPONENTS_LOAD_CANT_INITIALIZE
INSTALL COMPONENT 'file://component_audit_log_filter';
SET SESSION debug = '-d,audit_log_filter_file_open_failure';
--eval $count_udfs
--eval $count_sysvars
--source audit_abort_exempt_registered.inc

--echo # A component which the statement loads later fails
# Both components register the same functions, so the second one fails
INSTALL COMPONENT 'file://component_udf_reg_3_func';
--error ER_COMPONENTS_LOAD_CANT_INITIALIZE
INSTALL COMPONENT 'file://component_audit_log_filter', 'file://component_udf_reg_only_3_func';
UNINSTALL COMPONENT 'file://component_udf_reg_3_func';
SELECT COUNT(*) AS component_rows FROM mysql.component WHERE component_urn LIKE '%audit_log_filter%';
--eval $count_udfs
--eval $count_sysvars
--source audit_abort_exempt_registered.inc
--error ER_SP_DOES_NOT_EXIST
SELECT audit_log_filter_flush();
