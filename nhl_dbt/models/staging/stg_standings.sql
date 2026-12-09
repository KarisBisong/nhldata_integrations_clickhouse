{{ config(materialized='view') }}

with source as (

    -- _file is LowCardinality(String); cast to a plain String so derived
    -- columns (like pulled_at) can be stored in downstream tables.
    select
        cast(_file as String) as source_file,
        json
    from {{ source('raw', 'standings_r2') }}

),

files as (

    select
        source_file,
        parseDateTime(extract(source_file, '(\d{8}T\d{6}Z)'), '%Y%m%dT%H%i%sZ', 'UTC') as pulled_at,
        json
    from source

),

teams as (

    select
        source_file,
        pulled_at,
        team
    from files
    array join JSONExtractArrayRaw(json, 'standings') as team

)

select
    -- lineage
    source_file,
    pulled_at,

    -- context
    toDate(JSONExtractString(team, 'date'))                 as standings_date,
    JSONExtractUInt(team, 'seasonId')                       as season_id,
    JSONExtractUInt(team, 'gameTypeId')                     as game_type_id,

    -- team
    JSONExtractString(team, 'teamAbbrev', 'default')        as team_abbrev,
    JSONExtractString(team, 'teamName', 'default')          as team_name,
    JSONExtractString(team, 'teamCommonName', 'default')    as team_common_name,
    JSONExtractString(team, 'placeName', 'default')         as place_name,
    JSONExtractString(team, 'conferenceName')               as conference_name,
    JSONExtractString(team, 'divisionName')                 as division_name,
    JSONExtractString(team, 'teamLogo')                     as team_logo_url,

    -- ranks
    JSONExtractUInt(team, 'leagueSequence')                 as league_rank,
    JSONExtractUInt(team, 'conferenceSequence')             as conference_rank,
    JSONExtractUInt(team, 'divisionSequence')               as division_rank,
    JSONExtractUInt(team, 'wildcardSequence')               as wildcard_rank,

    -- record
    JSONExtractUInt(team, 'gamesPlayed')                    as games_played,
    JSONExtractUInt(team, 'wins')                           as wins,
    JSONExtractUInt(team, 'losses')                         as losses,
    JSONExtractUInt(team, 'otLosses')                       as ot_losses,
    JSONExtractUInt(team, 'points')                         as points,
    JSONExtractFloat(team, 'pointPctg')                     as point_pct,
    JSONExtractUInt(team, 'regulationWins')                 as regulation_wins,
    JSONExtractUInt(team, 'regulationPlusOtWins')           as regulation_plus_ot_wins,

    -- goals
    JSONExtractUInt(team, 'goalFor')                        as goals_for,
    JSONExtractUInt(team, 'goalAgainst')                    as goals_against,
    JSONExtractInt(team, 'goalDifferential')                as goal_differential,

    -- home / road / last 10
    JSONExtractUInt(team, 'homeWins')                       as home_wins,
    JSONExtractUInt(team, 'homeLosses')                     as home_losses,
    JSONExtractUInt(team, 'homeOtLosses')                   as home_ot_losses,
    JSONExtractUInt(team, 'roadWins')                       as road_wins,
    JSONExtractUInt(team, 'roadLosses')                     as road_losses,
    JSONExtractUInt(team, 'roadOtLosses')                   as road_ot_losses,
    JSONExtractUInt(team, 'l10Wins')                        as l10_wins,
    JSONExtractUInt(team, 'l10Losses')                      as l10_losses,
    JSONExtractUInt(team, 'l10OtLosses')                    as l10_ot_losses,

    -- streak
    JSONExtractString(team, 'streakCode')                   as streak_code,
    JSONExtractUInt(team, 'streakCount')                    as streak_count

from teams
