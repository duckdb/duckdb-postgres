include_directories(include)

add_subdirectory(dbconnector)
add_subdirectory(storage)

add_library(
  postgres_ext_library OBJECT
  postgres_aws.cpp
  postgres_binary_copy.cpp
  postgres_binary_file_reader.cpp
  postgres_binary_parser.cpp
  postgres_binary_reader.cpp
  postgres_column_check.cpp
  postgres_connection_string.cpp
  postgres_connection.cpp
  postgres_copy_from.cpp
  postgres_copy_to.cpp
  postgres_ducklake_stats.cpp
  postgres_extension.cpp
  postgres_filter_pushdown.cpp
  postgres_hstore.cpp
  postgres_parameters.cpp
  postgres_pin_connection.cpp
  postgres_prepared_statement.cpp
  postgres_query.cpp
  postgres_sql_translator.cpp
  postgres_sql_writer.cpp
  postgres_result_reader.cpp
  postgres_scanner.cpp
  postgres_secrets.cpp
  postgres_storage.cpp
  postgres_text_reader.cpp
  postgres_utils.cpp
  postgres_logging.cpp
  postgres_oauth.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:postgres_ext_library>
    PARENT_SCOPE)
