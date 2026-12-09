{{
    config(
        materialized='table',
        engine='MergeTree()',
        order_by='(standings_date, team_abbrev)'
    )
}}

-- Standings can be pulled several times a day; keep only the most recent
-- pull for each team on each standings date.
with latest_pull as (

    select *
    from {{ ref('stg_standings') }}
    order by pulled_at desc
    limit 1 by standings_date, team_abbrev

)

select
    -- grain: one row per team per standings date
    standings_date,
    team_abbrev,

    -- context
    season_id,
    game_type_id,
    team_name,
    team_common_name,
    place_name,
    conference_name,
    division_name,
    team_logo_url,

    -- ranks
    league_rank,
    conference_rank,
    division_rank,
    wildcard_rank,

    -- record
    games_played,
    wins,
    losses,
    ot_losses,
    points,
    point_pct,
    regulation_wins,
    regulation_plus_ot_wins,
    concat(toString(wins), '-', toString(losses), '-', toString(ot_losses))                as record,
    concat(toString(home_wins), '-', toString(home_losses), '-', toString(home_ot_losses)) as home_record,
    concat(toString(road_wins), '-', toString(road_losses), '-', toString(road_ot_losses)) as road_record,
    concat(toString(l10_wins), '-', toString(l10_losses), '-', toString(l10_ot_losses))    as last_10_record,
    concat(streak_code, toString(streak_count))                                            as streak,

    -- goals
    goals_for,
    goals_against,
    goal_differential,
    round(goals_for / nullIf(games_played, 0), 2)      as goals_for_per_game,
    round(goals_against / nullIf(games_played, 0), 2)  as goals_against_per_game,

    -- season outlook (82-game regular season, 2 points per win)
    toInt32(82) - toInt32(games_played)                as games_remaining,
    toInt32(round(point_pct * 164))                    as points_pace_82,

    -- lineage
    pulled_at as last_pulled_at,
    source_file

from latest_pull
