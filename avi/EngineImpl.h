#pragma once

#include "AviCache.h"
#include "ConnectionPool.h"
#include "Engine.h"
#include <macgyver/PostgreSQLConnection.h>
#include <atomic>
#include <memory>
#include <mutex>
#include <string>

namespace SmartMet::Engine::Avi
{
class Config;
class IResult;
enum class MessageScope;
}  // namespace SmartMet::Engine::Avi

namespace SmartMet
{
namespace Engine
{
namespace Avi
{

class EngineImpl : public Engine
{
 public:
  EngineImpl(std::string theConfigFileName);
  EngineImpl() = delete;

  StationQueryData queryStations(QueryOptions& queryOptions) const override;
  StationQueryData queryMessages(const StationIdList& stationIdList,
                                 const QueryOptions& queryOptions) const override;
  StationQueryData& joinStationAndMessageData(const StationQueryData& stationData,
                                              StationQueryData& messageData) const override;

  StationQueryData queryStationsAndMessages(QueryOptions& queryOptions) const override;

  QueryData queryRejectedMessages(const QueryOptions& queryOptions) const override;

  const FIRQueryData& queryFIRAreas() const override;

 protected:
  void init() override;
  void shutdown() override;

 private:
  static void validateTimes(const QueryOptions& queryOptions);
  static void validateParameters(const StringList& paramList,
                                 Validity validity,
                                 bool& messageColumnSelected);
  static void addKnownParameter(const std::string& param, Columns& columns);
  void validateStationIds(const Fmi::Database::PostgreSQLConnection& connection,
                          const StationIdList& stationIdList,
                          bool debug) const;
  void validateIcaos(const Fmi::Database::PostgreSQLConnection& connection,
                     const StringList& icaoList,
                     bool debug) const;
  static void validateIcaoFilters(const LocationOptions& locationOptions);
  void validateStationQuery(const Fmi::Database::PostgreSQLConnection& connection,
                            QueryOptions& queryOptions) const;
  static void eraseAutomaticColumns(Columns& columns);
  void validatePlaces(const Fmi::Database::PostgreSQLConnection& connection,
                      StringList& placeNameList,
                      bool debug) const;
  void validateCountries(const Fmi::Database::PostgreSQLConnection& connection,
                         const StringList& countryList,
                         bool debug) const;
  void validateWKTs(const Fmi::Database::PostgreSQLConnection& connection,
                    LocationOptions& locationOptions,
                    bool debug) const;
  void validateMessageTypes(const Fmi::Database::PostgreSQLConnection& connection,
                            const StringList& messageTypeList,
                            bool debug) const;

  static const Column* getMessageTableTimeColumn(const std::string& timeColumn);

  static const Column* getQueryColumn(const ColumnTable& tableColumns,
                                      Columns& columnList,
                                      const std::string& theQueryColumnName,
                                      bool& duplicate,
                                      int columnNumber = -1);

  static std::string buildStationQueryCoordinateExpressions(const Columns& columns);
  static void appendStationQuerySelectColumn(const Column& queryColumn, std::string& selectClause);
  static Columns buildStationQuerySelectClause(const StringList& paramList,
                                               bool selectStationListOnly,
                                               bool autoSelectDistance,
                                               std::string& selectClause,
                                               bool& firIdQuery);
  struct MessageSelectState;

  static void selectAutomaticMessageQueryColumns(QueryTable* queryTables,
                                                 const StringList& paramList,
                                                 bool routeQuery,
                                                 TableMap& tableMap,
                                                 std::string& selectClause,
                                                 bool& duplicate,
                                                 bool& icaoSelected);
  static void appendMessageQuerySelectColumn(const QueryTable& queryTable,
                                             const Column* queryColumn,
                                             std::string& selectClause);
  static void markMessageColumnSelected(const QueryTable& queryTable,
                                        const Column* queryColumn,
                                        MessageSelectState& state);
  static void selectMessageQueryParamColumn(QueryTable* queryTables,
                                            const std::string& param,
                                            TableMap& tableMap,
                                            MessageSelectState& state,
                                            std::string& selectClause);
  static TableMap buildMessageQuerySelectClause(QueryTable* queryTables,
                                                const StationIdList& stationIdList,
                                                const StringList& messageTypeList,
                                                const StringList& paramList,
                                                bool routeQuery,
                                                std::string& selectClause,
                                                bool& messageColumnSelected,
                                                bool& distinct);

  template <typename T>
  void loadQueryResult(const IResult& result,
                       bool debug,
                       T& queryData,
                       bool distinctRows = true,
                       int maxRows = 0) const;

  // Whether the in-memory cache can answer this message query (Phase 1:
  // latest valid messages at current time, non-spatial, non-rejected).
  bool isCacheable(const QueryOptions& queryOptions) const;

  // Execute generated SQL against the in-memory cache (DuckDB mirror).
  template <typename T>
  void executeQueryEmbedded(const std::string& query,
                            bool debug,
                            T& queryData,
                            bool distinctRows = true,
                            int maxRows = 0) const;
  template <typename T>
  void executeQuery(const Fmi::Database::PostgreSQLConnection& connection,
                    const std::string& query,
                    bool debug,
                    T& queryData,
                    bool distinctRows = true,
                    int maxRows = 0) const;
  template <typename T>
  void executeParamQuery(const Fmi::Database::PostgreSQLConnection& connection,
                         const std::string& query,
                         const std::string& queryArg,
                         bool debug,
                         T& queryData,
                         bool distinctRows = true,
                         int maxRows = 0) const;
  template <typename T, typename T2>
  void executeParamQuery(const Fmi::Database::PostgreSQLConnection& connection,
                         const std::string& query,
                         const T2& queryArgs,
                         bool debug,
                         T& queryData,
                         bool distinctRows = true,
                         int maxRows = 0) const;

  void queryStationsWithIds(const Fmi::Database::PostgreSQLConnection& connection,
                            const StationIdList& stationIdList,
                            const std::string& selectClause,
                            bool firIdQuery,
                            bool debug,
                            StationQueryData& queryData) const;
  void queryStationsWithIcaos(const Fmi::Database::PostgreSQLConnection& connection,
                              const StringList& icaoList,
                              const std::string& selectClause,
                              bool firIdQuery,
                              bool debug,
                              StationQueryData& queryData) const;
  void queryStationsWithCountries(const Fmi::Database::PostgreSQLConnection& connection,
                                  const StringList& countryList,
                                  const StringList& excludeIcaoList,
                                  const std::string& selectClause,
                                  bool firIdQuery,
                                  bool debug,
                                  StationQueryData& stationQueryData) const;
  void queryStationsWithPlaces(const Fmi::Database::PostgreSQLConnection& connection,
                               const StringList& placeList,
                               const std::string& selectClause,
                               bool firIdQuery,
                               bool debug,
                               StationQueryData& queryData) const;
  void queryStationsWithCoordinates(const Fmi::Database::PostgreSQLConnection& connection,
                                    const LocationOptions& locationOptions,
                                    const StringList& messageTypes,
                                    const std::string& selectClause,
                                    bool firIdQuery,
                                    bool debug,
                                    StationQueryData& queryData) const;
  void queryStationsWithWKTs(const Fmi::Database::PostgreSQLConnection& connection,
                             const LocationOptions& locationOptions,
                             const StringList& messageTypes,
                             const std::string& selectClause,
                             bool firIdQuery,
                             bool debug,
                             StationQueryData& queryData) const;
  void queryStationsWithBBoxes(const Fmi::Database::PostgreSQLConnection& connection,
                               const LocationOptions& locationOptions,
                               const std::string& selectClause,
                               bool firIdQuery,
                               bool debug,
                               StationQueryData& queryData) const;

  StationQueryData queryStations(const Fmi::Database::PostgreSQLConnection& connection,
                                 QueryOptions& queryOptions,
                                 bool validateQuery) const;
  StationQueryData queryMessages(const Fmi::Database::PostgreSQLConnection& connection,
                                 const StationIdList& stationIdList,
                                 const QueryOptions& queryOptions,
                                 bool validateQuery) const;
  std::string recordSetWithClause(const StationIdList& stationIdList,
                                  const QueryOptions& queryOptions) const;
  void addMessageValidityTable(const QueryOptions& queryOptions, TableMap& tableMap) const;
  void buildValidMessagesWithClause(const StationIdList& stationIdList,
                                    const QueryOptions& queryOptions,
                                    bool filterMETARs,
                                    bool excludeSPECIs,
                                    std::string& withClause,
                                    TableMap& tableMap) const;
  void addCreatedMessagesTables(const QueryOptions& queryOptions,
                                bool filterMETARs,
                                bool excludeSPECIs,
                                std::string& withClause,
                                TableMap& tableMap) const;
  StationQueryData* queryScopeStationsAndMessages(
      const Fmi::Database::PostgreSQLConnection& connection,
      QueryOptions& queryOptions,
      MessageScope scope,
      StationQueryData& stationData,
      StationQueryData& messageData,
      bool& validateQuery,
      StationQueryData* data) const;
  void runMessageQuery(const Fmi::Database::PostgreSQLConnection& connection,
                       const std::string& finalSql,
                       const QueryOptions& queryOptions,
                       int maxMessageRows,
                       StationQueryData& stationQueryData) const;

  void loadFIRAreas() const;

  std::string itsConfigFileName;
  std::shared_ptr<Config> itsConfig;
  std::unique_ptr<ConnectionPool> itsConnectionPool;
  std::unique_ptr<AviCache> itsCache;

  mutable std::mutex itsFIRMutex;
  mutable FIRQueryData itsFIRAreas;
  mutable std::atomic<FIRQueryData*> itsFIRAreasPtr = nullptr;
};  // class EngineImpl

}  // namespace Avi
}  // namespace Engine
}  // namespace SmartMet
