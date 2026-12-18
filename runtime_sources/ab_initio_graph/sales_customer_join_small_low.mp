@
{18|Type|XXGrepository|Primary_Name|XXGgraph|_ab_object_schema|0|_ab_semantic_schema|11|schema_version|34|root_id|0|ent_count|14|rel_count|16|}
{2010600005|XXGgraph|1|0|1|0|{|sales_customer_join_small|developer|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|AI_DB|/opt/abinitio/db|3|2|$|@{0|}}
{30001002|XXparameter|AI_SERIAL|/data/serial|3|2|$|@{0|}}
{30001002|XXparameter|MIN_QTY|1|3|2|$|@{0|}}
}}@0|}}
{2010505005|XXGtvertex|2|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Datasets/Input_Table.mdc|3|2|$|@{0|}}
{30001002|XXparameter|dbms|postgresql|3|2|$|@{0|}}
{30001002|XXparameter|config_file|$AI_DB/postgres.dbc|3|2|f$|@{0|}}
{30001002|XXparameter|table_spec|public.sales_txn|3|3|c|@{0|}}
{30001002|XXparameter|select_sql|SELECT txn_id, customer_id, quantity, unit_price FROM public.sales_txn|3|2|$|@{0|}}
{30001002|XXparameter|read_metadata|
record
  decimal(18) txn_id;
  decimal(18) customer_id;
  decimal(9) quantity;
  decimal(18,2) unit_price;
end
|3|1|l|@{0|}}
}}@0|@200000|100000|0|0|0|0|2|Input_Sales|Ab Initio Software|}
{2010505005|XXGtvertex|3|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Datasets/Input_Table.mdc|3|2|$|@{0|}}
{30001002|XXparameter|dbms|postgresql|3|2|$|@{0|}}
{30001002|XXparameter|config_file|$AI_DB/postgres.dbc|3|2|f$|@{0|}}
{30001002|XXparameter|table_spec|public.customer|3|3|c|@{0|}}
{30001002|XXparameter|select_sql|SELECT customer_id, customer_name, segment FROM public.customer|3|2|$|@{0|}}
{30001002|XXparameter|read_metadata|
record
  decimal(18) customer_id;
  string(",") customer_name;
  string(",") segment;
end
|3|1|l|@{0|}}
}}@0|@300000|100000|0|0|0|0|2|Input_Customers|Ab Initio Software|}
{2010505005|XXGtvertex|4|0|11|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Transform/Join.mdc|3|2|$|@{0|}}
{30001002|XXparameter|key|customer_id|3|2|$|@{0|}}
{30001002|XXparameter|join_type|inner|3|2|$|@{0|}}
{30001002|XXparameter|transform|
out :: join(in0, in1) =
begin
  out.txn_id :: in0.txn_id;
  out.customer_id :: in0.customer_id;
  out.quantity :: in0.quantity;
  out.unit_price :: in0.unit_price;
  out.customer_name :: in1.customer_name;
  out.segment :: in1.segment;
end;
|3|1|l|@{0|}}
{30001002|XXparameter|out_metadata|
record
  decimal(18) txn_id;
  decimal(18) customer_id;
  decimal(9) quantity;
  decimal(18,2) unit_price;
  string(",") customer_name;
  string(",") segment;
end
|3|1|l|@{0|}}
}}@0|@400000|100000|0|0|0|0|2|Join_Sales_Customer|Ab Initio Software|}
{2010503005|XXGfvertex|5|0|33|0|{|
{30100001|XXparameter_set|@@@@{{
{30001002|XXparameter|_ab_prototype|$AB_COMPONENTS/Datasets/Output_Table.mdc|3|2|$|@{0|}}
{30001002|XXparameter|dbms|postgresql|3|2|$|@{0|}}
{30001002|XXparameter|config_file|$AI_DB/postgres.dbc|3|2|f$|@{0|}}
{30001002|XXparameter|table_spec|public.sales_customer|3|3|c|@{0|}}
{30001002|XXparameter|write_metadata|
record
  decimal(18) txn_id;
  decimal(18) customer_id;
  decimal(9) quantity;
  decimal(18,2) unit_price;
  string(",") customer_name;
  string(",") segment;
end
|3|1|l|@{0|}}
}}@0|@500000|100000|0|0|0|0|4|Output_Sales_Customer|Ab Initio Software|}
{2010300001|XXGport|6|0|15|0|{|out|out|2|}}
{2010300001|XXGport|7|0|15|0|{|in|in|4|}}
{2010300001|XXGport|9|0|15|0|{|out|out|3|}}
{2010300001|XXGport|10|0|15|0|{|in|in|4|}}
{2010300001|XXGport|12|0|15|0|{|out|out|4|}}
{2010300001|XXGport|13|0|15|0|{|in|in|5|}}
{2010210004|XXGflow|8|0|9|0|{@{}@0|.5|.5|{0|}6|7|flow_Input_Sales_to_Join_Sales_Customer|}}
{2010210004|XXGflow|11|0|9|0|{@{}@0|.5|.5|{0|}9|10|flow_Input_Customers_to_Join_Sales_Customer|}}
{2010210004|XXGflow|14|0|9|0|{@{}@0|.5|.5|{0|}12|13|flow_Join_Sales_Customer_to_Output_Sales_Customer|}}
{30101001|XXGrel|1|2|contains|}
{30101001|XXGrel|1|3|contains|}
{30101001|XXGrel|1|4|contains|}
{30101001|XXGrel|1|5|contains|}
{30101001|XXGrel|2|6|has_port|}
{30101001|XXGrel|4|7|has_port|}
{30101001|XXGrel|6|8|flow_source|}
{30101001|XXGrel|8|7|flow_target|}
{30101001|XXGrel|3|9|has_port|}
{30101001|XXGrel|4|10|has_port|}
{30101001|XXGrel|9|11|flow_source|}
{30101001|XXGrel|11|10|flow_target|}
{30101001|XXGrel|4|12|has_port|}
{30101001|XXGrel|5|13|has_port|}
{30101001|XXGrel|12|14|flow_source|}
{30101001|XXGrel|14|13|flow_target|}
