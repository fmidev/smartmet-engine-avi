%define DIRNAME avi
%define LIBNAME smartmet-%{DIRNAME}
%define SPECNAME smartmet-engine-%{DIRNAME}
Summary: SmartMet aviation message engine
Name: %{SPECNAME}
Version: 26.12.30
Release: 1%{?dist}.fmi
License: MIT
Group: SmartMet/Engines
URL: https://github.com/fmidev/smartmet-engine-avi
Source0: %{name}.tar.gz
BuildRoot: %{_tmppath}/%{name}-%{version}-%{release}-root-%(%{__id_u} -n)

# https://fedoraproject.org/wiki/Changes/Broken_RPATH_will_fail_rpmbuild
%global __brp_check_rpaths %{nil}

%if 0%{?rhel} && 0%{rhel} < 9
%define smartmet_boost boost169
%else
%define smartmet_boost boost
%endif

BuildRequires: rpm-build
BuildRequires: gcc-c++
BuildRequires: make
BuildRequires: %{smartmet_boost}-devel
BuildRequires: zlib-devel
BuildRequires: bzip2-devel
BuildRequires: duckdb-devel
BuildRequires: smartmet-library-spine-devel >= 26.12.3
BuildRequires: smartmet-library-macgyver-devel >= 26.12.3
BuildRequires: smartmet-library-timeseries-devel >= 26.12.3
Requires: smartmet-library-macgyver >= 26.12.3
Requires: smartmet-library-spine >= 26.12.3
Requires: smartmet-library-timeseries >= 26.12.3
Requires: duckdb
#TestRequires: smartmet-library-spine-plugin-test
#TestRequires: smartmet-test-db
#TestRequires: smartmet-utils-devel
#TestRequires: smartmet-library-spine-devel >= 26.12.3
#TestRequires: smartmet-library-macgyver-devel >= 26.12.3
#TestRequires: smartmet-library-timeseries-devel >= 26.12.3
#TestRequires: zlib-devel
#TestRequires: bzip2-devel

%if 0%{?rhel} && 0%{rhel} == 8
Requires: libpqxx >= 1:7.7.0, libpqxx < 1:7.8.0
BuildRequires: libpqxx-devel >= 1:7.7.0, libpqxx-devel < 1:7.8.0
#TestRequires: libpqxx-devel >= 1:7.7.0, libpqxx-devel < 1:7.8.0
%else
%if 0%{?rhel} && 0%{rhel} == 9
Requires: libpqxx >= 1:7.9.0, libpqxx < 1:7.10.0
BuildRequires: libpqxx-devel >= 1:7.9.0, libpqxx-devel < 1:7.10.0
#TestRequires: libpqxx-devel >= 1:7.9.0, libpqxx-devel < 1:7.10.0
%else
%if 0%{?rhel} && 0%{rhel} >= 10
Requires: libpqxx >= 1:7.10.0, libpqxx < 1:7.11.0
BuildRequires: libpqxx-devel >= 1:7.10.0, libpqxx-devel < 1:7.11.0
#TestRequires: libpqxx-devel >= 1:7.10.0, libpqxx-devel < 1:7.11.0
%else
Requires: libpqxx
BuildRequires: libpqxx-devel
#TestRequires: libpqxx-devel
%endif
%endif
%endif

Provides: %{SPECNAME}
Obsoletes: smartmet-brainstorm-aviengine < 16.11.1
Obsoletes: smartmet-brainstorm-aviengine-debuginfo < 16.11.1

%description
SmartMet aviation message engine

%package -n %{SPECNAME}-devel
Summary: SmartMet %{SPECNAME} development headers
Group: SmartMet/Development
Provides: %{SPECNAME}-devel
Requires: %{SPECNAME} = %version-%release
Requires: smartmet-library-macgyver-devel
Requires: smartmet-library-spine-devel
Requires: smartmet-library-timeseries-devel
Obsoletes: smartmet-brainstorm-aviengine-devel < 16.11.1
%description -n %{SPECNAME}-devel
SmartMet %{SPECNAME} development headers.

%prep

%setup -q -n %{SPECNAME}
 
%build -q -n %{SPECNAME}
make %{_smp_mflags}

%install
%makeinstall

%clean
# rm -rf $RPM_BUILD_ROOT

%files -n %{SPECNAME}
%defattr(0755,root,root,0775)
%{_datadir}/smartmet/engines/%{DIRNAME}.so
%defattr(0644,root,root,0755)
%dir %{_datadir}/smartmet/config-schema
%{_datadir}/smartmet/config-schema/engines.avi.json

%files -n %{SPECNAME}-devel
%defattr(0664,root,root,0775)
%{_includedir}/smartmet/engines/%{DIRNAME}

%changelog
* Wed Dec 30 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.30-1.fmi
- A maxstations or maxrows setting of the engine above the built-in ceiling of 50000 stations or 100000 rows raises the ceiling, so that large queries such as world wide METAR queries can be allowed in the configuration

* Mon Dec 28 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.28-1.fmi
- Latest messages: the validity hours are joined by the message type

* Mon Dec 21 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.21-1.fmi
- Message queries are always limited: a maxstations or maxrows setting of 0 or less, or over the ceiling, now means the built-in ceiling of 50000 stations or 100000 rows instead of no limit

* Sun Dec 13 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.13-1.fmi
- Route queries: FIR scoped stations are joined once per FIR instead of once per route segment
- Route queries: stations and FIRs are first limited to the vicinity of the whole route
- New setting message.maxroutepoints (default 1000) limits the number of route points

* Fri Dec 11 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.11-1.fmi
- Removed redundant destructor declarations

* Thu Dec 10 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.10-1.fmi
- Message cache updates are transactional, a failed update leaves the mirror intact
- The cache is not used if no update has succeeded within updateintervalsec + safetymarginsec; the next update is a full reload
- Periodic full reloads (message.cache.fullreloadintervalsec, default 3600) remove messages and stations deleted from the database

* Fri Dec 04 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.4-1.fmi
- Added a schema of the configuration settings, installed as /usr/share/smartmet/config-schema/engines.avi.json

* Thu Dec 3 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.3-2.fmi
- Station search fixes: duplicates, several include filters, lower case country codes
- TAF valid_to is exclusive also for the latest TAF; all valid messages of messagevalidtime types with latestmessage=false

* Thu Dec 3 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.3-1.fmi
- Repackaged due to the ABI change of the date library in macgyver

* Wed Dec 2 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.12.2-1.fmi
- The FIR table is joined in all station queries selecting firid

* Fri Nov 27 2026 Andris Pavēnis <andris.pavenis@fmi.fi> 26.11.27-1.fmi
- Add cancelation check in possibly long operations

* Fri Nov 13 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.11.13-1.fmi
- Include cleanup: headers include what they use and prefer forward declarations,
  unnecessary includes removed. No functional changes, but code using these headers may
  need to add includes it used to get indirectly

* Sat Nov 7 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.11.7-2.fmi
- maxrows defaults to 50000 if not set

* Sat Nov 7 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.11.7-1.fmi
- Initialize member variables that some constructors left uninitialized

* Fri Nov 6 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.11.6-1.fmi
- Include the headers used directly instead of relying on transitive includes
- Rebuilt against the new macgyver AsyncTaskGroup ABI

* Fri Oct 23 2026 Pertti Kinnia <pertti.kinnia@fmi.fi> - 26.10.23-1.fmi
- Pooled PostgreSQL connections idle longer than the new postgis.maxidletime setting (s) are closed and reopened before use, to avoid queries stalling for ~15-20 minutes on connections silently dropped by a firewall/NAT
- New postgis settings connecttimeout (s), tcpusertimeout (ms), keepalivesidle, keepalivesinterval (s) and keepalivescount for detecting dead connections. All default to 0 = disabled, i.e. the old behaviour. The new settings can be host specific via a top level overrides list
- AviCache: libpqxx version compatibility simplified

* Sat Oct 17 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.10.17-1.fmi
- queryStationsAndMessages: keep the stations of all scopes in station-only queries
- Config: list messagevalidtime among the valid timerangetype values in the error message
- Split functions with a cognitive complexity above 25 into smaller helpers, no functional changes
- ABI change: new or changed members in installed headers, dependent packages must be rebuilt

* Fri Oct 16 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.10.16-1.fmi
- AviCache: compatibility with libpqxx 8
- Fixed compiler warnings and clang-tidy findings (unused code, unreachable code, empty statements, member initialization, parameter passing, noexcept), no functional changes

* Thu Oct 15 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.10.15-2.fmi
- Added an optional in-memory message cache (embedded DuckDB copy of the recent messages)
  that answers latest-valid-message queries at the current time without PostgreSQL
  (message.cache.* settings, disabled by default; requires the duckdb package)

* Thu Oct 15 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.10.15-1.fmi
- Fixed mechanical clang-tidy findings (internal linkage, unused parameters, initialization, redundant code), no functional changes
- Requires 26.10.15 versions of spine due to their ABI changes
- Fixed clang-tidy style findings (loops, nested conditionals, dead code)
- Fixed clang-tidy correctness findings (member initialization, rule of five, printf formats, dead stores)

* Sun Oct 11 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.10.11-1.fmi
- Use raw string literals and std::make_shared where clang-tidy suggests it, no functional changes

* Sat Oct 03 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.10.3-1.fmi
- Default postgis.port to 5432
- Load the FIR areas once and publish them safely

* Thu Sep 24 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.9.24-1.fmi
- Security: bind/escape the request-supplied WKT geometry via connection.quote()
  instead of concatenating it into the PostGIS SQL, closing the last unbound WKT
  sites in the station query builder.

* Sat Sep 19 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.9.19-1.fmi
- Repackaged due to Pool.h changes

* Mon Aug 31 2026 Andris Pavēnis <andris.pavenis@fmi.fi> 26.8.31-1.fmi
- Support messages with extra whitespace at start

* Thu Jul  9 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.7.9-1.fmi
- Fix swapped X accessors on BBox

* Wed Jun 24 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.6.24-1.fmi
- Mass rebuild

* Tue Apr 28 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.4.28-1.fmi
- Link explicitly against smartmet-library-macgyver (was relying on transitive linking)

* Mon Apr 13 2026 Mika Heiskanen <mika.heiskanen@fmi.fi> - 26.4.13-1.fmi
- Repackaged due to API changes

* Wed Feb  4 2026 Andris Pavēnis <andris.pavenis@fmi.fi> 26.2.4-1.fmi
- Update to proj-9.7, gdal-3.12, fmt-12

* Thu Jan  8 2026 Pertti Kinnia <pertti.kinnia@fmi.fi> 26.1.8-1.fmi
- Queries with (small) bboxes seemed occasionally to be slow (they were quite heavy anyway) if record_set's stations are not filtered at all; filter the stations using preselected station id list unless the number of stations exceeds the max limit (10000, currently not configurable, there are 30k+ stations in avidb_stations table). BRAINSTORM-3327

* Thu Dec 18 2025 Pertti Kinnia <pertti.kinnia@fmi.fi> 25.12.18-1.fmi
- Changes to SIGMET query logic (BRAINSTORM-3325)

* Wed Dec 10 2025 Mika Heiskanen <mika.heiskanen@fmi.fi> 25.12.10-2.fmi
- Default initialize POD types

* Wed Dec 10 2025 Mika Heiskanen <mika.heiskanen@fmi.fi> 25.12.10-1.fmi
- New release version

* Mon Dec  8 2025 Pertti Kinnia <pertti.kinnia@fmi.fi> 25.12.8-1.fmi
- New release version; changes needed by edr SWIM requirements (BRAINSTORM-3256)

* Tue Dec  2 2025 Andris Pavēnis <andris.pavenis@fmi.fi> 25.12.2-2.fmi
- Repackage due to Fmi::Pool<> changes

* Wed Nov  5 2025 Andris Pavēnis <andris.pavenis@fmi.fi> 25.11.5-1.fmi
- Repackage due to Fmi::PostgreSQLConnection changes

* Thu Oct 30 2025 Andris Pavēnis <andris.pavenis@fmi.fi> 25.10.30-1.fmi
- Repackage due to Fmi::Pool<> bugfix (smartmet-library-macgyver)

* Wed Oct 15 2025 Andris Pavēnis <andris.pavenis@fmi.fi> 25.10.15-1.fmi
- Repackage due to smartmet-library-macgyber ABI changes

* Tue Sep 30 2025 Mika Heiskanen <mika.heiskanen@fmi.fi> - 25.9.30-1.fmi
- Repackaged

* Thu Sep  4 2025 Andris Pavēnis <andris.pavenis@fmi.fi> 25.9.4-1.fmi
- Use Fmi::Database::PostgreSQLConnectionPool instead of opening new connection each time

* Fri Aug 22 2025 Andris Pavēnis <andris.pavenis@fmi.fi> 25.8.22-1.fmi
- Move engine engine implementation to derived class and add support of engine disabling

* Thu Feb 20 2025 Andris Pavēnis <andris.pavenis@fmi.fi> 25.2.20-1.fmi
- Update to gdal-3.10, geos-3.13 and proj-9.5

* Wed Feb 19 2025 Pertti Kinnia <pertti.kinnia@fmi.fi> 25.2.19-1.fmi
- When using bbox(es), message query now filters stations with given bbox(es)/maxdistance, not with preselected station id list (BRAINSTORM-3136)

* Fri Nov  8 2024 Andris Pavēnis <andris.pavenis@fmi.fi> 24.11.8-1.fmi
- Repackage due to smartmet-library-spine ABI changes

* Sat Sep 28 2024 Mika Heiskanen <mika.heiskanen@fmi.fi> - 24.9.28-1.fmi
- Repackaged due to PostgreSQLConnection ABI change

* Wed Aug  7 2024 Andris Pavēnis <andris.pavenis@fmi.fi> 24.8.7-2.fmi
- Fix requires (RHEL9, libpxx)

* Wed Aug  7 2024 Andris Pavēnis <andris.pavenis@fmi.fi> 24.8.7-1.fmi
- Update to gdal-3.8, geos-3.12, proj-94 and fmt-11

* Fri Jul 12 2024 Andris Pavēnis <andris.pavenis@fmi.fi> 24.7.12-1.fmi
- Replace many boost library types with C++ standard library ones

* Wed May 29 2024 Andris Pavēnis <andris.pavenis@fmi.fi> 24.5.29-1.fmi
- Repackage due to smartmet-library-timeseries changes

* Thu May 16 2024 Andris Pavēnis <andris.pavenis@fmi.fi> 24.5.16-1.fmi
- Clean up boost date-time uses

* Tue May  7 2024 Andris Pavēnis <andris.pavenis@fmi.fi> 24.5.7-1.fmi
- Use Date library (https://github.com/HowardHinnant/date) instead of boost date_time

* Fri Feb 23 2024 Mika Heiskanen <mika.heiskanen@fmi.fi> 24.2.23-2.fmi
- Full repackaging

* Fri Feb 23 2024 Mika Heiskanen <mika.heiskanen@fmi.fi> 24.2.23-1.fmi
- Full repackaging

* Fri Jul 28 2023 Andris Pavēnis <andris.pavenis@fmi.fi> 23.7.28-1.fmi
- Repackage due to bulk ABI changes in macgyver/newbase/spine

* Wed Jun 14 2023 Pertti Kinnia <pertti.kinnia@fmi.fi> 23.6.14-1.fmi
- Using UPPER(requesticao) when validating request icao codes against station table; UPPER() was left off when code was changed to use parametrized sql

* Wed May 31 2023 Pertti Kinnia <pertti.kinnia@fmi.fi> 23.5.31-1.fmi
- Using parametrized SQL to validate user input (BRAINSTORM-2010)
- Disabled some deprecated/invalid tests and some test results have changed (new stations added)

* Mon Feb 20 2023 Andris Pavēnis <andris.pavenis@fmi.fi> 23.2.20-1.fmi
- SQL generation update (use PostgreSQLConnection::quote)

* Fri Dec 16 2022 Mika Heiskanen <mika.heiskanen@fmi.fi> - 22.12.16-1.fmi
- Repackaged since PostgreSQLConnection ABI changed

* Thu Oct  6 2022 Pertti Kinnia <pertti.kinnia@fmi.fi> 22.10.6-1.fmi
- Added support for IWXXM messages; BRAINSTORM-905

* Fri Jun 17 2022 Andris Pavēnis <andris.pavenis@fmi.fi> 22.6.17-1.fmi
- Add support for RHEL9. Update libpqxx to 7.7.0 (rhel8+) and fmt to 8.1.1

* Tue May 24 2022 Mika Heiskanen <mika.heiskanen@fmi.fi> - 22.5.24-1.fmi
- Repackaged due to NFmiArea ABI changes

* Tue Mar  8 2022 Mika Heiskanen <mika.heiskanen@fmi.fi> - 22.3.8-1.fmi
- Use the new TimeSeries library

* Thu Jan 27 2022 Pertti Kinnia <pertti.kinnia@fmi.fi> 22.1.27-1.fmi
- Using half open range when querying valid messages; BS-2245

* Tue Jan 25 2022 Pertti Kinnia <pertti.kinnia@fmi.fi> 22.1.25-1.fmi
- TAF's are stored e.g. every n'th (3rd) hour between xx:20 and xx:40 and then published. If configured, during publication hour delay latest messages until xx:40 for messages having 'messagevalidtime' time restriction. Take publication time into account with time range query too when querying valid messages (when validrangemessages=1); BRAINSTORM-2239

* Tue Dec  7 2021 Andris Pavēnis <andris.pavenis@fmi.fi> 21.12.7-1.fmi
- Update to postgresql 13 and gdal 3.3

* Tue Sep  7 2021 Andris Pavēnis <andris.pavenis@fmi.fi> 21.9.7-1.fmi
- Rebuild due to dependency changes

* Tue Aug 31 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.8.31-1.fmi
- Repackaged due to Spine ABI changes

* Tue Aug 17 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.8.17-1.fmi
- Repackaged due to Reactor ABI changes related to shutdowns

* Thu Jul  8 2021 Andris Pavēnis <andris.pavenis@fmi.fi> 21.7.8-1.fmi
- Use libpqxx7 for RHEL8

* Mon Jul  5 2021 Andris Pavēnis <andris.pavenis@fmi.fi> 21.7.5-1.fmi
- Use Fmi::Database::PostgreSQLConnection instead of local implementation

* Thu Jan 14 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.1.14-1.fmi
- Repackaged smartmet to resolve debuginfo issues

* Fri Jan  8 2021 Andris Pavenis <andris.pavenis@fmi.fi> - 21.1.8-1.fmi
- Build update (use makefile.inc, do not use cmake in director test)

* Tue Jan  5 2021 Mika Heiskanen <mika.heiskanen@fmi.fi> - 21.1.5-1.fmi
- Upgraded libpqxx dependency

* Wed Sep 23 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.9.23-1.fmi
- Use Fmi::Exception instead of Spine::Exception
- New release version

* Tue Sep 22 2020 Pertti Kinnia <pertti.kinnia@fmi.fi> - 20.9.22-1.fmi
- Support for querying global scoped message types (e.g. SWX, TCA, VAA) for flight route (BS-1840)

* Fri Aug 21 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.8.21-1.fmi
- Upgrade to fmt 6.2

* Fri Jun 12 2020 Pertti Kinnia <pertti.kinnia@fmi.fi> - 20.6.12-1.fmi
- Configured message type scope (station, fir area or global) based queries (BS-1840)

* Mon Jun  8 2020 Pertti Kinnia <pertti.kinnia@fmi.fi> - 20.6.8-1.fmi
- Use FIR areas to query SIGMET, AIRMET, ARS and WXREP messages, and temporarily use FIR areas to query SWX, TCA and VAA messages too (BS-1833)
- Use message type restriction for record_set CTE to speed up queries (BS-1838)
- Upgraded libpqxx dependencies
- Use message type restriction for record_set CTE

* Sat Apr 18 2020 Mika Heiskanen <mika.heiskanen@fmi.fi> - 20.4.18-1.fmi
- Upgraded to Boost 1.69

* Thu Mar 19 2020 Pertti Kinnia <pertti.kinnia@fmi.fi> - 20.3.19-1.fmi
- Added support for excluding finnish SPECIs (BS-1779)

* Mon Jan 20 2020 Andris Pavēnis <andris.pavenis@fmi.fi> - 20.1.20-1.fmi
- Return latest messages from all routes in case of distinct=0

* Fri May 10 2019 Pertti Kinnia <pertti.kinnia@fmi.fi> - 19.5.10-1.fmi
- Ignoring IWXXM messages (BRAINSTORM-1582)

* Mon Sep 24 2018 Pertti Kinnia <pertti.kinnia@fmi.fi> - 18.9.24-2.fmi
- Restored 'message_id' column name/alias for latest_messages CTE

* Mon Sep 24 2018 Pertti Kinnia <pertti.kinnia@fmi.fi> - 18.9.24-1.fmi
- Returning latest message by latest message time and creation time instead of max message_id (BS-1286)
- Escaping input literals (icao code, place (station name), country code etc) (BS-1352)
- Fixed messirheading grouping (type) for 'MessageValidTimeRangeLatest' message type (BS-1340)

* Wed Jul 25 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.7.25-1.fmi
- Prefer nullptr over NULL

* Sat Apr  7 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.4.7-1.fmi
- Upgrade to boost 1.66

* Tue Mar 20 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.3.20-1.fmi
- Full repackaging of the server

* Fri Feb  9 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.2.9-1.fmi
- Repackaged since base class SmartMetEngine size changed

* Mon Jan 15 2018 Mika Heiskanen <mika.heiskanen@fmi.fi> - 18.1.15-1.fmi
- Recompiled with latest libpqxx

* Mon Aug 28 2017 Mika Heiskanen <mika.heiskanen@fmi.fi> - 17.8.28-1.fmi
- Upgrade to boost 1.65

* Wed Mar 15 2017 Mika Heiskanen <mika.heiskanen@fmi.fi> - 17.3.15-1.fmi
- Recompiled since Spine::Exception changed

* Tue Mar 14 2017 Mika Heiskanen <mika.heiskanen@fmi.fi> - 17.3.14-1.fmi
- Switched to use macgyver StringConversion tools

* Wed Jan  4 2017 Mika Heiskanen <mika.heiskanen@fmi.fi> - 17.1.4-1.fmi
- Changed to use renamed SmartMet base libraries

* Wed Nov 30 2016 Mika Heiskanen <mika.heiskanen@fmi.fi> - 16.11.30-1.fmi
- Using test database in sample configuration
- No installation for configuration

* Tue Nov  1 2016 Mika Heiskanen <mika.heiskanen@fmi.fi> - 16.11.1-1.fmi
- Namespace changed

* Tue Sep  6 2016 Mika Heiskanen <mika.heiskanen@fmi.fi> - 16.9.6-1.fmi
- New exception handler

* Mon Aug 15 2016 Mika Heiskanen <mika.heiskanen@fmi.fi> - 16.8.15-1.fmi
- Full recompile

* Tue Jun 14 2016 Mika Heiskanen <mika.heiskanen@fmi.fi> - 16.6.14-1.fmi
- Full recompile

* Thu Jun  2 2016 Mika Heiskanen <mika.heiskanen@fmi.fi> - 16.6.2-1.fmi
- Full recompile

* Wed Jun  1 2016 Mika Heiskanen <mika.heiskanen@fmi.fi> - 16.6.1-1.fmi
- Added graceful shutdown

* Fri Mar  4 2016 Tuomo Lauri <tuomo.lauri@fmi.fi> - 16.3.4-1.fmi
- Applying metar filtering when queyrying messages created within given time range.

* Tue Feb  9 2016 Tuomo Lauri <tuomo.lauri@fmi.fi> - 16.2.9-1.fmi
- Rebuilt against the new TimeSeries::Value definition

* Tue Feb  2 2016 Tuomo Lauri <tuomo.lauri@fmi.fi> - 16.2.2-1.fmi
- Now using Timeseries::None - type

* Mon Jan 18 2016 Mika Heiskanen <mika.heiskanen@fmi.fi> - 16.1.18-1.fmi
- newbase API changed, full recompile

* Mon Dec 14 2015 Tuomo Lauri <tuomo.lauri@fmi.fi> - 15.12.14-1.fmi
- Added query for messages created within given time range.
- Added configuration for SPECI and LOWWIND messages

* Thu Dec  3 2015 Tuomo Lauri <tuomo.lauri@fmi.fi> - 15.12.3-1.fmi
- Various adjustments to behaviour

* Thu Nov 26 2015 Tuomo Lauri <tuomo.lauri@fmi.fi> - 15.11.26-1.fmi
- TAF time handling corrected

* Wed Nov 25 2015 Tuomo Lauri <tuomo.lauri@fmi.fi> - 15.11.25-1.fmi
- Now conforming to the current specifications

* Wed Nov 18 2015 Tuomo Lauri <tuomo.lauri@fmi.fi> - 15.11.18-1.fmi
- Optimized queries
- Better handling of TAF-messages

* Mon Nov  9 2015 Mika Heiskanen <mika.heiskanen@fmi.fi> - 15.11.9-1.fmi
- Using fast case conversion without locale locks when possible

* Mon Oct 26 2015 Mika Heiskanen <mika.heiskanen@fmi.fi> - 15.10.26-1.fmi
- Added proper debuginfo packaging

* Mon Oct 12 2015 Tuomo Lauri <tuomo.lauri@fmi.fi> - 15.10.12-1.fmi
- Ignored duplicate messages
- Adjusted message validity times

* Tue Sep 29 2015 Tuomo Lauri <tuomo.lauri@fmi.fi> - 15.9.29-1.fmi
- Specification updates

* Wed Aug 26 2015 Tuomo Lauri <tuomo.lauri@fmi.fi> - 15.8.26-1.fmi
- Fixed errorneous ORDER BY clause

* Thu Aug 20 2015 Tuomo Lauri <tuomo.lauri@fmi.fi> - 15.8.20-1.fmi
- Bugfixes

* Tue Aug 18 2015 Mika Heiskanen <mika.heiskanen@fmi.fi> - 15.8.18-1.fmi
- Recompile forced by brainstorm API changes

* Mon Aug 17 2015 Mika Heiskanen <mika.heiskanen@fmi.fi> - 15.8.17-1.fmi
- Use -fno-omit-frame-pointer to improve perf use

* Fri Aug 14 2015 Mika Heiskanen <mika.heiskanen@fmi.fi> - 15.8.14-1.fmi
- Full recompile due to string formatting changes

* Wed Aug 12 2015 Tuomo Lauri <tuomo.lauri@fmi.fi> - 15.8.12-1.fmi
- Removed debug outputting and configuration

* Tue Aug  4 2015 Tuomo Lauri <tuomo.lauri@fmi.fi> - 15.8.4-1.fmi
  - Initial release of aviation message engine
