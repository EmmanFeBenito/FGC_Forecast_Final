import requests
import pandas as pd
import time
import queue
import threading
import random
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

class SmartStartGGAPI:
    def __init__(self, api_token):
        self.base_url = "https://api.start.gg/gql/alpha"
        self.api_token = api_token
        self.session = requests.Session()
        retries = Retry(total=5, backoff_factor=1, status_forcelist=[500, 502, 503, 504], allowed_methods=["POST"])
        self.session.mount('https://', HTTPAdapter(max_retries=retries))
        self.session.headers.update({
            'Authorization': f'Bearer {api_token}',
            'Content-Type': 'application/json',
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'
        })
        self.request_queue = queue.Queue()
        self.results = {}
        self.request_count = 0
        self.rate_limit_lock = threading.Lock()
        self.next_valid_request_time = 0
        self.last_actual_request_time = 0
        
    def add_to_queue(self, query_type, identifier, query, variables=None, priority=1):
        self.request_queue.put({'type': query_type, 'id': identifier, 'query': query, 'variables': variables or {}, 'priority': priority, 'timestamp': datetime.now()})
    
    def process_queue(self, max_requests=2000):
        processed = 0
        while not self.request_queue.empty() and processed < max_requests:
            request_data = self.request_queue.get()
            result = self.make_safe_request(request_data['query'], request_data['variables'])
            self.results[request_data['id']] = {'type': request_data['type'], 'data': result, 'timestamp': datetime.now()}
            processed += 1
            print(f"Processed {processed}/{max_requests} - {request_data['type']}")

    def make_safe_request(self, query, variables=None, retries=4):
        for attempt in range(retries):
            try:
                with self.rate_limit_lock:
                    current_time = time.time()
                    if self.next_valid_request_time > current_time:
                        time.sleep(self.next_valid_request_time - current_time + 0.1)
                        current_time = time.time()
                    time_since_last = current_time - self.last_actual_request_time
                    if time_since_last < 0.65: time.sleep(0.65 - time_since_last)
                    self.last_actual_request_time = time.time()

                payload = {'query': query, 'variables': variables or {}}
                response = self.session.post(self.base_url, json=payload, timeout=30)
                self.request_count += 1
                
                if response.status_code == 429:
                    retry_after = int(response.headers.get('Retry-After', 15))
                    print(f"⚠️ RATE LIMIT HIT! Pausing ALL threads for {retry_after}s...")
                    with self.rate_limit_lock: self.next_valid_request_time = time.time() + retry_after + 1.0
                    time.sleep(retry_after + 1)
                    continue
                if response.status_code >= 500:
                    time.sleep(5)
                    continue
                
                response.raise_for_status()
                data = response.json()
                if 'errors' in data:
                    err_msg = data['errors'][0].get('message', 'Unknown error')
                    if 'complexity' in err_msg.lower(): time.sleep(2)
                    else: return None
                return data['data']
            except Exception as e:
                if attempt < retries - 1: time.sleep(2 * (attempt + 1) + random.random())
        return None

class TournamentDataCollector:
    def __init__(self, api_token):
        self.api = SmartStartGGAPI(api_token)
        self.target_players = {}
        self.target_teams = [] 
        self.one_year_ago = int((datetime.now() - timedelta(days=365)).timestamp())
        self.target_game_name = None

    def get_tournament_events_only(self, slug):
        query = """query TournamentEvents($slug: String!) { tournament(slug: $slug) { events { id name numEntrants videogame { name } } } }"""
        self.api.add_to_queue('tourney_events', slug, query, {'slug': slug}, 1)
        self.api.process_queue(max_requests=1)
        result = self.api.results.get(slug)
        if result and result.get('data') and result['data'].get('tournament'): return result['data']['tournament']['events']
        return []

    def collect_tournament_data(self, target_tournament_slug, target_event_id=None):
        target_players, target_game, target_teams = self.get_tournament_players_and_game(target_tournament_slug, target_event_id)
        if not target_players:
            print("No players found in target tournament")
            return None
            
        self.target_players = target_players
        self.target_game_name = target_game
        target_player_ids = list(target_players.keys())
        print(f"Found {len(target_player_ids)} target players in {target_game}")
        
        # 1. Fetch History
        player_tournaments = self.get_all_player_tournaments_parallel(target_players)
        
        # 2. Extract History (Using Fixed Placement Logic)
        combined_histories = self.extract_history_from_sets(player_tournaments)
        
        tournament_csv = self.save_tournament_data(target_tournament_slug, combined_histories)
        teams_csv = self.save_team_data(target_tournament_slug, target_teams)
        print(f"Tournament data saved: {tournament_csv}")
        
        # 3. H2H
        shared_tournaments = self.find_shared_tournaments(player_tournaments)
        head_to_head_data = []
        h2h_csv = None
        if shared_tournaments:
            print(f"Found {len(shared_tournaments)} tournaments with 2+ target players")
            shared_tournament_details = self.batch_process_tournament_sets(shared_tournaments)
            head_to_head_data = self.extract_head_to_head_matches(shared_tournament_details, target_players)
            print(f"Found {len(head_to_head_data)} head-to-head matches")
            h2h_csv = self.save_head_to_head_data(target_tournament_slug, head_to_head_data)
        
        return {
            'csv_files': {'tournament_data': tournament_csv, 'head_to_head_data': h2h_csv, 'team_data': teams_csv},
            'statistics': {
                'target_players': len(target_player_ids), 'game': target_game,
                'total_tournaments': len(combined_histories), 'shared_tournaments': len(shared_tournaments),
                'head_to_head_matches': len(head_to_head_data), 'api_requests': self.api.request_count
            }
        }

    def get_tournament_players_and_game(self, slug, target_event_id=None):
        print(f"Scanning tournament structure for: {slug}...")
        query_info = """query TournamentInfo($slug: String!) { tournament(slug: $slug) { name events { id name numEntrants videogame { name } } } }"""
        self.api.add_to_queue('tourney_info', slug, query_info, {'slug': slug}, 1)
        self.api.process_queue(max_requests=1)
        result = self.api.results.get(slug)
        if not result or not result.get('data') or not result['data'].get('tournament'): return {}, None, []

        events = result['data']['tournament']['events']
        if not events: return {}, None, []
        
        target_event = None
        if target_event_id:
            for e in events:
                if str(e['id']) == str(target_event_id): target_event = e; break
        if not target_event:
            sorted_events = sorted(events, key=lambda x: x.get('numEntrants') or 0, reverse=True)
            target_event = sorted_events[0]
        
        game_name = target_event.get('videogame', {}).get('name', 'Unknown Game')
        event_id = target_event['id']
        event_name = target_event['name']
        
        print(f"Targeting Event: '{event_name}' ({game_name}) - {target_event.get('numEntrants')} entrants")
        
        players = {}
        teams = [] 
        page = 1
        per_page = 40 
        while True:
            query_entrants = """query EventEntrants($eventId: ID!, $page: Int!, $perPage: Int!) { event(id: $eventId) { entrants(query: {page: $page, perPage: $perPage}) { pageInfo { totalPages } nodes { id name participants { player { id gamerTag } } } } } }"""
            req_id = f"entrants_{event_id}_p{page}"
            self.api.add_to_queue('event_entrants', req_id, query_entrants, {'eventId': event_id, 'page': page, 'perPage': per_page}, 1)
            self.api.process_queue(max_requests=1)
            res = self.api.results.get(req_id)
            if not res or not res.get('data') or not res['data'].get('event'): break
            entrants_data = res['data']['event']['entrants']
            nodes = entrants_data.get('nodes', [])
            if not nodes: break
            for node in nodes:
                team_members = []
                member_ids = []
                for participant in node['participants']:
                    if participant.get('player'):
                        p = participant['player']
                        # FORCE STRING ID
                        str_id = str(int(float(p['id']))) if p['id'] else "0"
                        players[str_id] = p
                        team_members.append(p['gamerTag'])
                        member_ids.append(str_id)
                teams.append({'team_name': node['name'], 'members': team_members, 'member_ids': member_ids})
            print(f"  Collected {len(players)} players...", end='\r')
            if page >= entrants_data['pageInfo']['totalPages']: break
            page += 1
        print(f"\nSuccessfully loaded {len(players)} unique players.")
        return players, game_name, teams
    
    def get_all_player_tournaments_parallel(self, players):
        print("Getting set history for all players...")
        def get_single_player_tournaments(player_id, player_info):
            return self.get_player_tournaments_simple(player_id, player_info)
        player_data_map = {}
        player_list = list(players.items())
        with ThreadPoolExecutor(max_workers=2) as executor:
            future_to_player = {executor.submit(get_single_player_tournaments, pid, info): (pid, info) for pid, info in player_list}
            for future in as_completed(future_to_player):
                player_id, player_info = future_to_player[future]
                try:
                    data = future.result()
                    if data: player_data_map[player_id] = {'player': player_info, 'sets': data}
                except Exception as e: print(f"Error getting history for {player_info['gamerTag']}: {e}")
        return player_data_map
    
    def get_player_tournaments_simple(self, player_id, player_info):
        # We explicitly request 'entrant.standing.placement' here
        query = """query PlayerSetsDetailed($playerId: ID!, $perPage: Int!) { player(id: $playerId) { id gamerTag sets(perPage: $perPage, page: 1) { nodes { id event { id name numEntrants videogame { name } tournament { id slug name startAt } } slots { entrant { id participants { player { id gamerTag } } standing { placement } } } } } } }"""
        self.api.add_to_queue('player_history', player_id, query, {'playerId': player_id, 'perPage': 60}, 2)
        self.api.process_queue(max_requests=1)
        result = self.api.results.get(player_id)
        valid_sets = []
        if result and result['data'] and result['data']['player'] and result['data']['player']['sets']:
            sets_data = result['data']['player']['sets']['nodes']
            for s in sets_data:
                if not s['event']: continue
                game = s['event']['videogame']['name']
                t_date = s['event']['tournament']['startAt']
                if self.target_game_name and game != self.target_game_name: continue
                if t_date and t_date >= self.one_year_ago: valid_sets.append(s)
        return valid_sets

    def extract_history_from_sets(self, player_tournaments):
        print("Extracting history from matches (Correcting Placement Logic)...")
        combined_data = []
        tournament_placements = {} 
        
        for p_id, p_obj in player_tournaments.items():
            sets = p_obj['sets']
            target_tag = p_obj['player']['gamerTag'].lower()
            
            for s in sets:
                event = s['event']
                tourney = event['tournament']
                
                my_placement = None
                
                for slot in s['slots']:
                    entrant = slot.get('entrant')
                    if not entrant: continue
                    
                    is_me = False
                    for p in entrant.get('participants', []):
                        p_data = p.get('player', {})
                        p_real_id = str(p_data.get('id', ''))
                        p_real_tag = p_data.get('gamerTag', '').lower()
                        
                        # Match ID or Tag
                        if p_real_id == str(p_id) or p_real_tag == target_tag:
                            is_me = True
                            break
                    
                    if is_me:
                        # FIXED: Look into ENTRANT -> STANDING -> PLACEMENT
                        # Do NOT look at slot -> standing
                        standing = entrant.get('standing')
                        if standing:
                            my_placement = standing.get('placement')
                        break
                
                if my_placement and my_placement > 0:
                    key = (p_id, tourney['id'])
                    # Store best placement found (smaller number is better)
                    if key not in tournament_placements:
                        tournament_placements[key] = {
                            'player_id': p_id,
                            'player_tag': p_obj['player']['gamerTag'],
                            'tournament_id': tourney['id'],
                            'tournament_name': tourney['name'],
                            'tournament_slug': tourney['slug'],
                            'tournament_date': datetime.fromtimestamp(tourney['startAt']).strftime('%Y-%m-%d') if tourney['startAt'] else 'Unknown',
                            'placement': my_placement,
                            'event_name': event['name'],
                            'total_entrants': event['numEntrants']
                        }
                    else:
                        # If we find a better placement for the same event, update it
                        if my_placement < tournament_placements[key]['placement']:
                            tournament_placements[key]['placement'] = my_placement

        combined_data = list(tournament_placements.values())
        print(f"Extracted {len(combined_data)} history records.")
        return combined_data

    def find_shared_tournaments(self, player_tournaments):
        tourney_map = {}
        for p_id, p_obj in player_tournaments.items():
            for s in p_obj['sets']:
                t_id = s['event']['tournament']['id']
                if t_id not in tourney_map:
                    tourney = s['event']['tournament']
                    tourney_map[t_id] = {'slug': tourney['slug'], 'name': tourney['name'], 'date': tourney['startAt'], 'players': set()}
                tourney_map[t_id]['players'].add(p_id)
        shared = {}
        for t_id, info in tourney_map.items():
            if len(info['players']) >= 2:
                shared[t_id] = info
                shared[t_id]['players'] = list(info['players'])
        return shared

    def batch_process_tournament_sets(self, shared_tournaments):
        print(f"Processing sets for {len(shared_tournaments)} shared tournaments...")
        tournament_details = {}
        tournament_list = list(shared_tournaments.items())
        batch_size = 12
        for i in range(0, len(tournament_list), batch_size):
            batch = tournament_list[i:i+batch_size]
            print(f"Processing tournaments {i+1}-{min(i+batch_size, len(tournament_list))}/{len(tournament_list)}")
            for tourney_id, tourney_info in batch:
                query = """query TournamentSets($slug: String!) { tournament(slug: $slug) { id name startAt events { id name videogame { name } sets(perPage: 30) { nodes { id slots { entrant { id name participants { player { id gamerTag } } } standing { placement } } } } } } }"""
                self.api.add_to_queue('tournament_sets', tourney_id, query, {'slug': tourney_info['slug']}, 4)
            self.api.process_queue(max_requests=len(batch))
            for tourney_id, tourney_info in batch:
                result = self.api.results.get(tourney_id)
                if result and result['data'] and result['data']['tournament']:
                    tournament_details[tourney_id] = result['data']['tournament']
        return tournament_details

    def extract_head_to_head_matches(self, tournament_details, target_players):
        head_to_head_matches = []
        target_player_ids = set(target_players.keys())
        for tourney_id, tourney_data in tournament_details.items():
            matches = self.extract_matches_from_tournament(tourney_data, target_player_ids)
            head_to_head_matches.extend(matches)
        return head_to_head_matches
    
    def extract_matches_from_tournament(self, tourney_data, target_player_ids):
        matches = []
        for event in tourney_data.get('events', []):
            event_game = event.get('videogame', {}).get('name', 'Unknown')
            if event_game != self.target_game_name: continue
            sets = event.get('sets', {}).get('nodes', [])
            for set_data in sets:
                match = self.analyze_set_for_h2h(set_data, target_player_ids, tourney_data)
                if match: matches.append(match)
        return matches
    
    def analyze_set_for_h2h(self, set_data, target_player_ids, tourney_data):
        slots = set_data.get('slots', [])
        if len(slots) != 2: return None
        entrants_in_match = []
        for slot in slots:
            entrant = slot.get('entrant')
            if not entrant: continue
            is_target = False
            for participant in entrant.get('participants', []):
                # FORCE STRING ID
                pid = str(participant.get('player', {}).get('id'))
                if pid in target_player_ids:
                    is_target = True; break
            if is_target:
                standing = slot.get('standing', {}) or {}
                entrants_in_match.append({'id': entrant.get('id'), 'name': entrant.get('name', 'Unknown'), 'placement': standing.get('placement')})
        if len(entrants_in_match) == 2:
            e1, e2 = entrants_in_match[0], entrants_in_match[1]
            winner_id = e1['id'] if e1['placement'] == 1 else e2['id'] if e2['placement'] == 1 else None
            if winner_id:
                winner = e1 if e1['id'] == winner_id else e2
                loser = e2 if e1['id'] == winner_id else e1
                score = self.get_set_score(set_data['id'])
                return {'player1_id': e1['id'], 'player1_tag': e1['name'], 'player2_id': e2['id'], 'player2_tag': e2['name'], 'winner_id': winner['id'], 'winner_tag': winner['name'], 'loser_id': loser['id'], 'loser_tag': loser['name'], 'score': score, 'set_id': set_data.get('id', 'Unknown'), 'tournament_name': tourney_data.get('name', 'Unknown'), 'tournament_date': datetime.fromtimestamp(tourney_data.get('startAt', 0)).strftime('%Y-%m-%d')}
        return None

    def get_set_score(self, set_id):
        query = """query SetScore($setId: ID!) { set(id: $setId) { slots { standing { stats { score { value } } } } } }"""
        self.api.add_to_queue('set_score', f"score_{set_id}", query, {'setId': set_id}, 5)
        self.api.process_queue(max_requests=1)
        result = self.api.results.get(f"score_{set_id}")
        if result and result['data'] and result['data']['set']:
            slots = result['data']['set']['slots']
            if len(slots) == 2:
                s1 = slots[0].get('standing', {}).get('stats', {}).get('score', {}).get('value', 0)
                s2 = slots[1].get('standing', {}).get('stats', {}).get('score', {}).get('value', 0)
                return f"{s1}-{s2}"
        return "0-0"

    def save_tournament_data(self, target_slug, combined_histories):
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        filename = f"tournament_data_{target_slug.replace('/', '_')}_{timestamp}.csv"
        df = pd.DataFrame(combined_histories)
        # Ensure player_id is string in CSV
        if not df.empty:
            df['player_id'] = df['player_id'].astype(str)
            df = df.sort_values(['player_tag', 'tournament_date'])
        df.to_csv(filename, index=False)
        return filename
    
    def save_team_data(self, target_slug, teams):
        if not teams: return None
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        filename = f"team_data_{target_slug.replace('/', '_')}_{timestamp}.csv"
        data = []
        for t in teams:
            row = {'team_name': t['team_name']}
            for i, (name, pid) in enumerate(zip(t['members'], t['member_ids'])):
                row[f'member_{i+1}'] = name
                # Ensure IDs are strings
                row[f'member_id_{i+1}'] = str(pid)
            data.append(row)
        df = pd.DataFrame(data)
        df.to_csv(filename, index=False)
        return filename

    def save_head_to_head_data(self, target_slug, head_to_head_data):
        if not head_to_head_data: return None
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        filename = f"head_to_head_matches_{target_slug.replace('/', '_')}_{timestamp}.csv"
        h2h_data = []
        for match in head_to_head_data:
            h2h_data.append({'player1_id': match['player1_id'], 'player1_tag': match['player1_tag'], 'player2_id': match['player2_id'], 'player2_tag': match['player2_tag'], 'winner_id': match['winner_id'], 'winner_tag': match['winner_tag'], 'loser_id': match['loser_id'], 'loser_tag': match['loser_tag'], 'score': f"'{match['score']}", 'set_id': match['set_id'], 'tournament_name': match['tournament_name'], 'tournament_date': match['tournament_date']})
        df = pd.DataFrame(h2h_data)
        if not df.empty: df = df.sort_values(['tournament_date', 'player1_tag'])
        df.to_csv(filename, index=False)
        return filename

def main():
    API_TOKEN = "eedc3bb80f49c2e1e45d32c2bb649336"
    if API_TOKEN == "YOUR_TOKEN_HERE": print("Please set your API token!"); return
    collector = TournamentDataCollector(API_TOKEN)
    tournament_slug = input("Enter tournament slug: ").strip()
    if not tournament_slug: print("No tournament provided"); return
    start_time = time.time()
    data = collector.collect_tournament_data(tournament_slug)
    end_time = time.time()
    if data:
        print(f"Collection complete in {end_time - start_time:.2f} seconds!")
        print(f"Target players: {data['statistics']['target_players']}")
        print(f"Total tournaments: {data['statistics']['total_tournaments']}")
        print(f"Shared tournaments: {data['statistics']['shared_tournaments']}")
        print(f"Head-to-head matches: {data['statistics']['head_to_head_matches']}")
        print(f"API requests: {data['statistics']['api_requests']}")
        print(f"CSV files: {data['csv_files']}")
if __name__ == "__main__": main()