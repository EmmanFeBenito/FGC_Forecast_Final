import pandas as pd
import math
import random
import collections
import datetime

HISTORY_FILE = 'Tournament_History_Larger_Sample.csv'
MATCHES_FILE = 'Head-to-Head-Matches_Larger_Sample.csv'
TEAMS_FILE = None 

NUM_SIMULATIONS = 1000
CONFIDENCE_WEIGHT = 3
HALF_LIFE_DAYS = 180 
DEFAULT_NEW_PLAYER_SKILL = 0.2  

def load_and_process_data():
    print("Loading data...")
    history = pd.read_csv(HISTORY_FILE)
    matches = pd.read_csv(MATCHES_FILE)
    
    if 'player_id' in history.columns:
        history['player_id'] = history['player_id'].apply(lambda x: str(int(float(x))) if pd.notnull(x) else "0")
        
    teams_df = None
    if TEAMS_FILE:
        try:
            teams_df = pd.read_csv(TEAMS_FILE)
            id_cols = [c for c in teams_df.columns if 'member_id_' in c]
            for col in id_cols:
                teams_df[col] = teams_df[col].apply(lambda x: str(int(float(x))) if pd.notnull(x) else "0")
            print(f"Loaded {len(teams_df)} teams for simulation.")
        except Exception as e:
            print(f"Could not load teams file: {e}")

    history['tournament_date'] = pd.to_datetime(history['tournament_date'])
    matches['tournament_date'] = pd.to_datetime(matches['tournament_date'])
    
    if not history.empty:
        latest_date = history['tournament_date'].max()
    else:
        latest_date = datetime.datetime.now()
        
    if not matches.empty:
        max_match_date = matches['tournament_date'].max()
        if not pd.isna(max_match_date) and max_match_date > latest_date:
            latest_date = max_match_date
            
    print(f"Reference Date: {latest_date.date()}")

    history['percentile'] = history['placement'] / history['total_entrants']
    history['recency'] = history['tournament_date'].apply(lambda x: 0.5 ** ((latest_date - x).days / HALF_LIFE_DAYS))

    def get_weighted_skill(group):
        if group['recency'].sum() == 0: return DEFAULT_NEW_PLAYER_SKILL
        return (group['percentile'] * group['recency']).sum() / group['recency'].sum()

    stats_by_id = history.groupby('player_id').apply(get_weighted_skill, include_groups=False).reset_index(name='avg_percentile')
    stats_by_id['rank_strength'] = 1.0 / stats_by_id['avg_percentile']
    
    strength_map = stats_by_id.set_index('player_id')['rank_strength'].to_dict()

    matches['recency'] = matches['tournament_date'].apply(lambda x: 0.5 ** ((latest_date - x).days / HALF_LIFE_DAYS))

    def parse_score(row):
        try:
            s = str(row['score']).replace("'", "").strip()
            parts = s.split('-')
            if len(parts) == 2:
                return max(int(parts[0]), int(parts[1])), min(int(parts[0]), int(parts[1]))
            return 0, 0
        except:
            return 0, 0
            
    if not matches.empty:
        matches[['w_games', 'l_games']] = matches.apply(parse_score, axis=1, result_type='expand')
    else:
        matches['w_games'] = 0
        matches['l_games'] = 0

    return matches, strength_map, teams_df

def get_rank_strength_by_id(pid, strength_map):
    """Helper to safely get a player's strength using their ID string"""
    return strength_map.get(pid, 1.0 / DEFAULT_NEW_PLAYER_SKILL)

def get_team_strength(team_name, teams_df, strength_map):
    """Calculates combined strength for a team using Member IDs"""
    default_score = 1.0 / DEFAULT_NEW_PLAYER_SKILL
    
    if teams_df is None:
        return default_score
    
    team_row = teams_df[teams_df['team_name'] == team_name]
    if team_row.empty:
        return default_score
    
    total_strength = 0
    id_cols = [c for c in teams_df.columns if 'member_id_' in c]
    
    valid_members = 0
    for col in id_cols:
        pid = team_row.iloc[0][col]
        if pid and pid != "0":
            strength = get_rank_strength_by_id(pid, strength_map)
            total_strength += strength
            valid_members += 1
            
    if valid_members == 0:
        return default_score
        
    return total_strength

def get_win_probability(p1_tag, p2_tag, matches_df, strength_map, teams_df=None):
    if p2_tag == "Bye": return 1.0
    if p1_tag == "Bye": return 0.0

    h2h_prob = None
    confidence = 0

    if not matches_df.empty:
        h2h = matches_df[((matches_df['player1_tag'] == p1_tag) & (matches_df['player2_tag'] == p2_tag)) |
                         ((matches_df['player1_tag'] == p2_tag) & (matches_df['player2_tag'] == p1_tag))]
        
        if not h2h.empty:
            p1_weighted_wins = 0
            total_weighted_games = 0
            for _, row in h2h.iterrows():
                w = row['recency']
                if row['winner_tag'] == p1_tag:
                    p1_weighted_wins += (row['w_games'] * w)
                    total_weighted_games += ((row['w_games'] + row['l_games']) * w)
                else:
                    p1_weighted_wins += (row['l_games'] * w)
                    total_weighted_games += ((row['w_games'] + row['l_games']) * w)
            
            if total_weighted_games > 0:
                h2h_prob = p1_weighted_wins / total_weighted_games
                confidence = total_weighted_games / (total_weighted_games + CONFIDENCE_WEIGHT)

    s1 = get_team_strength(p1_tag, teams_df, strength_map)
    s2 = get_team_strength(p2_tag, teams_df, strength_map)
    
    rank_prob = s1 / (s1 + s2)

    if h2h_prob is not None:
        return (h2h_prob * confidence) + (rank_prob * (1 - confidence))
    else:
        return rank_prob


def run_simulation():
    matches, strength_map, teams_df = load_and_process_data()
    
    entrants = []
    
    if teams_df is not None:
        entrants = teams_df['team_name'].tolist()
        print(f"Simulating Bracket with {len(entrants)} Entrants...")
        
    elif TOURNAMENT_ENTRANTS:
        entrants = TOURNAMENT_ENTRANTS
    else:
        print("No entrants found.")
        return
        
    print(f"\nSimulating {NUM_SIMULATIONS} tournaments...")
    
    winners = []
    for i in range(NUM_SIMULATIONS):
        current_entrants = entrants.copy()
        random.shuffle(current_entrants)
        
        n = len(current_entrants)
        bracket_size = 2**math.ceil(math.log2(n))
        current_round = current_entrants + ["Bye"] * (bracket_size - n)
        
        while len(current_round) > 1:
            next_round = []
            for j in range(0, len(current_round), 2):
                p1 = current_round[j]
                p2 = current_round[j+1]
                
                if random.random() < get_win_probability(p1, p2, matches, strength_map, teams_df):
                    next_round.append(p1)
                else:
                    next_round.append(p2)
            current_round = next_round
            
        winners.append(current_round[0])

    print(f"\n{'='*40}")
    print(f"🏆 FORECAST RESULTS ({NUM_SIMULATIONS} Runs) 🏆")
    print(f"{'='*40}")
    
    counts = collections.Counter(winners)
    rank = 1
    
    for player, wins in counts.most_common():
        print(f"{rank}. {player}: {(wins/NUM_SIMULATIONS)*100:.1f}%")
        rank += 1

    all_winners = set(counts.keys())
    zero_win_players = [p for p in entrants if p not in all_winners]
    for player in zero_win_players:
        print(f"{rank}. {player}: 0.0%")
        rank += 1

if __name__ == "__main__":
    run_simulation()