// ======================================================================

#pragma once

#include <spine/ConfigBase.h>
#include <algorithm>
#include <iosfwd>
#include <list>
#include <string>

namespace libconfig
{
class Config;
class Setting;
}  // namespace libconfig

namespace SmartMet
{
namespace Engine
{
namespace Avi
{
enum class TimeRangeType
{
  NullTimeRange = 0,
  ValidTimeRange,
  ValidTimeRangeLatest,
  MessageValidTimeRange,
  MessageValidTimeRangeLatest,  // e.g. TAF; if valid from/to times are NULL (NIL messages), query
                                // like MessageTimeRange
  MessageTimeRange,
  MessageTimeRangeLatest,
  CreationValidTimeRange,
  CreationValidTimeRangeLatest
};

std::ostream& operator<<(std::ostream& os, TimeRangeType t);

enum class MessageScope
{
  NoScope = 0,
  StationScope,
  FIRScope,
  GlobalScope
};

std::ostream& operator<<(std::ostream& os, MessageScope s);

class MessageType
{
 public:
  bool operator==(const std::string& theMessageType) const
  {
    return (std::find(itsTypes.begin(), itsTypes.end(), theMessageType) != itsTypes.end());
  }

  void addType(const std::string& theType) { itsTypes.push_back(theType); }
  void setScope(MessageScope theScope) { itsScope = theScope; }
  void setTimeRangeType(TimeRangeType theTimeRangeType) { itsTimeRangeType = theTimeRangeType; }
  void setValidityHours(unsigned int theValidityHours) { itsValidityHours = theValidityHours; }
  void setLatestMessageOnly(bool theLatestMessageOnly)
  {
    itsLatestMessageOnly = theLatestMessageOnly;
  }
  void addMessirPattern(const std::string& theMessirPattern)
  {
    itsMessirPatterns.push_back(theMessirPattern);
  }
  void setQueryRestrictionHours(const std::string& hours) { itsQueryRestrictionHours = hours; }
  void addQueryRestrictionIcaoPattern(const std::string& theIcaoPattern)
  {
    itsQueryRestrictionIcaoPatterns.push_back(theIcaoPattern);
  }
  void addQueryRestrictionCountryCode(const std::string& theCountryCode)
  {
    itsQueryRestrictionCountryCodes.push_back(theCountryCode);
  }
  void setQueryRestrictionStartMinute(int minute) { itsQueryRestrictionStartMinute = minute; }
  void setQueryRestrictionEndMinute(int minute) { itsQueryRestrictionEndMinute = minute; }

  const std::list<std::string>& getMessageTypes() const { return itsTypes; }
  MessageScope getScope() const { return itsScope; }
  TimeRangeType getTimeRangeType() const { return itsTimeRangeType; }
  bool hasValidityHours() const
  {
    return ((itsTimeRangeType == TimeRangeType::MessageValidTimeRange) ||
            (itsTimeRangeType == TimeRangeType::MessageValidTimeRangeLatest) ||
            (itsTimeRangeType == TimeRangeType::MessageTimeRange) ||
            (itsTimeRangeType == TimeRangeType::MessageTimeRangeLatest));
  }
  unsigned int getValidityHours() const { return itsValidityHours; }
  bool getLatestMessageOnly() const { return itsLatestMessageOnly; }
  const std::list<std::string>& getMessirPatterns() const { return itsMessirPatterns; }
  const std::string& getQueryRestrictionHours() const { return itsQueryRestrictionHours; }
  const std::list<std::string>& getQueryRestrictionIcaoPatterns() const
  {
    return itsQueryRestrictionIcaoPatterns;
  }
  const std::list<std::string>& getQueryRestrictionCountryCodes() const
  {
    return itsQueryRestrictionCountryCodes;
  }
  int getQueryRestrictionStartMinute() const { return itsQueryRestrictionStartMinute; }
  int getQueryRestrictionEndMinute() const { return itsQueryRestrictionEndMinute; }

 private:
  std::list<std::string> itsTypes;
  MessageScope itsScope = MessageScope::StationScope;
  TimeRangeType itsTimeRangeType = TimeRangeType::NullTimeRange;
  unsigned int itsValidityHours = 0;
  bool itsLatestMessageOnly = false;
  std::list<std::string> itsMessirPatterns;  // Querying latest messages grouped additionally by
                                             // messir_heading (e.g. GAFOR; FBFI41..., FBFI42...,
                                             // FBFI43...)
  std::string itsQueryRestrictionHours;      // TAF query restriction hours (e.g. 2,5,8,...)
  std::list<std::string> itsQueryRestrictionIcaoPatterns;  // ... icao patterns
  std::list<std::string> itsQueryRestrictionCountryCodes;  // ... country codes
  int itsQueryRestrictionStartMinute = 0;                  // ... starting minute (e.g. 20)
  int itsQueryRestrictionEndMinute = 0;                    // ... ending minute (e.g. 40)
};

using MessageTypes = std::list<MessageType>;

class Config : public SmartMet::Spine::ConfigBase
{
 public:
  ~Config() override;
  Config(const std::string& theFileName);
  Config() = delete;
  Config(const Config&) = delete;
  Config& operator=(const Config&) = delete;

  const std::string& getHost() const { return itsHost; }
  int getPort() const { return itsPort; }
  const std::string& getDatabase() const { return itsDatabase; }
  const std::string& getUsername() const { return itsUsername; }
  const std::string& getPassword() const { return itsPassword; }
  const std::string& getEncoding() const { return itsEncoding; }
  unsigned getStartConnections() const { return startConnections; }
  unsigned getMaxConnections() const { return maxConnections; }
  unsigned getConnectTimeout() const { return itsConnectTimeout; }
  unsigned getTcpUserTimeout() const { return itsTcpUserTimeout; }
  unsigned getKeepalivesIdle() const { return itsKeepalivesIdle; }
  unsigned getKeepalivesInterval() const { return itsKeepalivesInterval; }
  unsigned getKeepalivesCount() const { return itsKeepalivesCount; }
  unsigned getMaxIdleTime() const { return itsMaxIdleTime; }
  int getMaxMessageStations() const { return itsMaxMessageStations; }
  int getMaxMessageRows() const { return itsMaxMessages; }
  int getMaxRoutePoints() const { return itsMaxRoutePoints; }
  int getRecordSetStartTimeOffsetHours() const { return itsRecordSetStartTimeOffsetHours; }
  int getRecordSetEndTimeOffsetHours() const { return itsRecordSetEndTimeOffsetHours; }
  bool getFilterFIMETARxxx() const { return itsFilterFIMETARxxx; }
  const std::list<std::string>& getFilterFIMETARxxxExcludeIcaos() const
  {
    return itsFilterFIMETARxxxExcludeIcaos;
  }

  // In-memory message cache (DuckDB mirror)
  bool getCacheEnabled() const { return itsCacheEnabled; }
  unsigned getCacheDurationHours() const { return itsCacheDurationHours; }
  unsigned getCacheUpdateIntervalSec() const { return itsCacheUpdateIntervalSec; }
  unsigned getCacheSafetyMarginSec() const { return itsCacheSafetyMarginSec; }
  unsigned getCacheFullReloadIntervalSec() const { return itsCacheFullReloadIntervalSec; }
  bool getCacheShadowCompare() const { return itsCacheShadowCompare; }
  unsigned getCacheMemoryLimitMb() const { return itsCacheMemoryLimitMb; }

  const MessageTypes& getMessageTypes() const { return itsMessageTypes; }

 private:
  void readPostgisSettings(const libconfig::Config& theConfig,
                           const std::string& theConfigFileName);
  void readMessageQuerySettings(const libconfig::Config& theConfig,
                                const std::string& theConfigFileName);
  void readCacheSettings(const libconfig::Config& theConfig, const std::string& theConfigFileName);
  void readFIMETARFilterSettings(const libconfig::Config& theConfig,
                                 const std::string& theConfigFileName);
  void readFIMETARExcludeIcaos(const libconfig::Config& theConfig,
                               const std::string& theConfigFileName);
  std::list<std::string> readMessageTypes(const libconfig::Config& theConfig,
                                          const std::string& theConfigFileName);
  MessageType readMessageType(const libconfig::Config& theConfig,
                              libconfig::Setting& typeSetting,
                              const std::string& blockName,
                              const std::string& theConfigFileName,
                              std::list<std::string>& knownMessageTypes);
  void readMessageTypeNames(const libconfig::Config& theConfig,
                            libconfig::Setting& typeSetting,
                            const std::string& blockName,
                            const std::string& theConfigFileName,
                            std::list<std::string>& knownMessageTypes,
                            MessageType& messageType);
  void readMessageScope(libconfig::Setting& typeSetting,
                        const std::string& blockName,
                        const std::string& theConfigFileName,
                        MessageType& messageType);
  bool readMessageTimeRangeType(libconfig::Setting& typeSetting,
                                const std::string& blockName,
                                const std::string& theConfigFileName,
                                MessageType& messageType);

  std::string itsHost;
  int itsPort = 5432;
  std::string itsDatabase;
  std::string itsUsername;
  std::string itsPassword;
  std::string itsEncoding;

  unsigned startConnections = 5;
  unsigned maxConnections = 10;

  // Hardening against a pooled connection being silently dropped (no FIN/RST) by something
  // stateful on the network path (firewall, NAT, ...). All default to 0 (disabled) - unchanged
  // behavior unless explicitly configured. The tcp user timeout and keepalive settings are
  // passed to libpq as the connection parameters connect_timeout, tcp_user_timeout and
  // keepalives_*.
  unsigned itsConnectTimeout = 0;      // seconds; max time to wait for a (re)connect
  unsigned itsTcpUserTimeout = 0;      // milliseconds; max time sent data may stay unacknowledged
  unsigned itsKeepalivesIdle = 0;      // seconds of inactivity before the first keepalive probe
  unsigned itsKeepalivesInterval = 0;  // seconds between unacknowledged keepalive probes
  unsigned itsKeepalivesCount = 0;     // unacknowledged probes before the connection is dead
  unsigned itsMaxIdleTime = 0;         // seconds; pooled connections idle longer than this are
                                       // closed and reopened before being handed out

  int itsMaxMessageStations = 0;  // if config/query value not given or <= 0, the ceiling 50000
  int itsMaxMessages = 50000;     // if config/query value <= 0, the ceiling 100000
  int itsMaxRoutePoints = 1000;   // if config value <= 0, unlimited

  // Database has no indexes for message table's valid_from and valid_to columns used to restrict
  // query for some message types.
  //
  // For better throughput message_time column (indexed, primary/partition key) is used to first
  // load all possible rows needed by the
  // query into a 'record_set' (CTE; WITH clause / runtime query table) using configurable offsets
  // expanding the message_time range
  // to include messages that can be valid at/within the time instant/range requested.
  //
  // Message type specific time restrictions/queries are then applied to the record_set.

  unsigned int itsRecordSetStartTimeOffsetHours = 0;  // record_set's starting message_time as # of
                                                  // hours backwards from observation time / time
                                                  // range start time
  unsigned int itsRecordSetEndTimeOffsetHours = 0;  // record_set's ending message_time as # of
                                                    // hours forwards from observation time / time
                                                    // range end time

  MessageTypes itsMessageTypes;

  // Currently METARs from some finnish stations are stored twice into the database, with and
  // without "METAR" in the beginning of message.
  // Only messages LIKE "METAR%" (surrounding whitespace is trimmed off before matching) are
  // returned by default if configuration has setting "message.filter_FI_METARxxx.filter" with
  // value true.
  // Stations can be excluded from filtering by listing their icao code in configuration setting
  // "message.filter_FI_METARxxx.excludeicaos"

  bool itsFilterFIMETARxxx;
  std::list<std::string> itsFilterFIMETARxxxExcludeIcaos;

  // In-memory message cache (DuckDB mirror). Disabled by default; opt-in.
  bool itsCacheEnabled = false;
  unsigned itsCacheDurationHours = 48;      // hours of avidb_messages kept in the mirror
  unsigned itsCacheUpdateIntervalSec = 10;  // background refresh interval
  unsigned itsCacheSafetyMarginSec = 600;   // re-read window for late/updated rows
  bool itsCacheShadowCompare = false;       // run both PG and cache and diff (rollout)
  unsigned itsCacheMemoryLimitMb = 0;       // 0 = unlimited / DuckDB default
  unsigned itsCacheFullReloadIntervalSec = 3600;  // periodic full reload, 0 = never
};  // class Config

}  // namespace Avi
}  // namespace Engine
}  // namespace SmartMet

// ======================================================================
