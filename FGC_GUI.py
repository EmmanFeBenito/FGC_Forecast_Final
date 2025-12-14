import tkinter as tk
from tkinter import ttk, scrolledtext, messagebox
import threading
import sys
import pandas as pd
import importlib
import traceback
import os

try:
    import FGC_Data
    import MrPredictor
except ImportError as e:
    print(f"Error: Could not import required files.\nDetails: {e}")

class PrintRedirector:
    def __init__(self, text_widget):
        self.text_widget = text_widget
    def write(self, text):
        self.text_widget.after(0, self._append_text, text)
    def _append_text(self, text):
        self.text_widget.configure(state='normal')
        self.text_widget.insert(tk.END, text)
        self.text_widget.see(tk.END)
        self.text_widget.configure(state='disabled')
    def flush(self): pass

class FGCPredictorApp:
    def __init__(self, root):
        self.root = root
        self.root.title("FGC Tournament Predictor")
        self.root.geometry("950x750")

        input_frame = ttk.LabelFrame(root, text="Configuration", padding=10)
        input_frame.pack(fill="x", padx=10, pady=5)

        ttk.Label(input_frame, text="start.gg API Token:").grid(row=0, column=0, sticky="w", padx=5)
        self.token_entry = ttk.Entry(input_frame, width=50, show="*") 
        self.token_entry.grid(row=0, column=1, columnspan=2, sticky="w", padx=5)
        self.token_entry.insert(0, "eedc3bb80f49c2e1e45d32c2bb649336")

        ttk.Label(input_frame, text="Tournament Slug:").grid(row=1, column=0, sticky="w", padx=5, pady=5)
        self.slug_entry = ttk.Entry(input_frame, width=40)
        self.slug_entry.grid(row=1, column=1, sticky="w", padx=5, pady=5)
        
        self.load_events_btn = ttk.Button(input_frame, text="Step 1: Load Events", command=self.start_load_events)
        self.load_events_btn.grid(row=1, column=2, sticky="w", padx=5)

        ttk.Label(input_frame, text="Select Event:").grid(row=2, column=0, sticky="w", padx=5, pady=5)
        self.event_combo = ttk.Combobox(input_frame, width=48, state="readonly")
        self.event_combo.grid(row=2, column=1, columnspan=2, sticky="w", padx=5, pady=5)
        self.event_combo.set("Enter slug and click 'Load Events' first...")

        self.run_btn = ttk.Button(input_frame, text="Step 2: RUN PREDICTION", command=self.start_process)
        self.run_btn.grid(row=3, column=0, columnspan=3, pady=10, sticky="ew")

        log_frame = ttk.LabelFrame(root, text="Process Log & Results", padding=10)
        log_frame.pack(fill="both", expand=True, padx=10, pady=5)
        self.log_text = scrolledtext.ScrolledText(log_frame, state='disabled', height=20, font=("Arial", 10))
        self.log_text.pack(fill="both", expand=True)

        self.event_map = {}

    def start_load_events(self):
        token = self.token_entry.get().strip()
        slug = self.slug_entry.get().strip()
        if not token or not slug:
            messagebox.showerror("Error", "Please enter an API Token and Tournament Slug.")
            return
        self.load_events_btn.config(state="disabled")
        self.event_combo.set("Loading events...")
        thread = threading.Thread(target=self.fetch_events_thread, args=(token, slug))
        thread.daemon = True
        thread.start()

    def fetch_events_thread(self, token, slug):
        try:
            importlib.reload(FGC_Data)
            collector = FGC_Data.TournamentDataCollector(token)
            original_stdout = sys.stdout
            sys.stdout = PrintRedirector(self.log_text)
            print(f"Fetching event list for: {slug}...")
            events = collector.get_tournament_events_only(slug)
            sys.stdout = original_stdout
            self.root.after(0, self.update_event_dropdown, events)
        except Exception as e:
            print(f"Error fetching events: {e}")
            self.root.after(0, lambda: self.event_combo.set("Error loading events"))
            self.root.after(0, lambda: self.load_events_btn.config(state="normal"))

    def update_event_dropdown(self, events):
        self.load_events_btn.config(state="normal")
        if not events:
            self.event_combo.set("No events found!")
            return
        display_values = []
        self.event_map = {}
        events.sort(key=lambda x: x['numEntrants'] or 0, reverse=True)
        for e in events:
            name = e['name']
            game = e.get('videogame', {}).get('name', 'Unknown')
            count = e.get('numEntrants', 0)
            label = f"{name} | {game} ({count} Entrants)"
            display_values.append(label)
            self.event_map[label] = e['id']
        self.event_combo['values'] = display_values
        self.event_combo.current(0)
        print("Events loaded. Please select one and run.")

    def start_process(self):
        token = self.token_entry.get().strip()
        slug = self.slug_entry.get().strip()
        selected_label = self.event_combo.get()
        target_event_id = self.event_map.get(selected_label)
        if not token or not slug:
            messagebox.showerror("Error", "Please provide API Token and Slug.")
            return
        if not target_event_id:
            if not messagebox.askyesno("Warning", "You haven't selected a specific event. Run in auto-detect mode?"):
                return
        self.run_btn.config(state="disabled")
        self.log_text.config(state="normal")
        self.log_text.delete(1.0, tk.END)
        self.log_text.config(state="disabled")
        thread = threading.Thread(target=self.run_pipeline, args=(token, slug, target_event_id))
        thread.daemon = True
        thread.start()

    def run_pipeline(self, token, slug, target_event_id):
        original_stdout = sys.stdout
        sys.stdout = PrintRedirector(self.log_text)
        try:
            print("--- STEP 1: INITIALIZING DATA COLLECTION ---")
            importlib.reload(FGC_Data)
            collector = FGC_Data.TournamentDataCollector(token)
            print(f"Fetching data for: {slug}")
            
            data_results = collector.collect_tournament_data(slug, target_event_id)
            if not data_results:
                print("\n❌ Data collection failed or returned no data.")
                return

            print("\n--- STEP 2: INSPECTING & CLEANING DATA ---")
            raw_tourney_file = data_results['csv_files']['tournament_data']
            raw_h2h_file = data_results['csv_files']['head_to_head_data']
            raw_team_file = data_results['csv_files'].get('team_data')

            if not raw_tourney_file:
                 print("❌ No tournament history file generated.")
                 return

            print(f"Reading file: {raw_tourney_file}")
            df_raw = pd.read_csv(raw_tourney_file)

            deleted_rows = df_raw[df_raw['placement'] == 0].copy()
            df_clean = df_raw[df_raw['placement'] != 0].copy()
            
            num_deleted = len(deleted_rows)
            print(f"\nEntries being removed (Placement 0/Disqualified): {num_deleted}")
            if num_deleted > 0:
                log_filename = "deleted_entries_log.csv"
                deleted_rows.to_csv(log_filename, index=False)
                print(f"📄 Full log of deleted entries saved to: {log_filename}")

            cleaned_hist_file = f"Cleaned_{raw_tourney_file}"
            df_clean.to_csv(cleaned_hist_file, index=False)
            print(f"\nCleaned data saved to: {cleaned_hist_file}")
            
            final_h2h_file = raw_h2h_file
            if raw_h2h_file:
                print(f"Using Head-to-Head file: {final_h2h_file}")
            else:
                print("⚠️ No Head-to-Head data found, creating dummy file.")
                final_h2h_file = "empty_h2h.csv"
                pd.DataFrame(columns=['player1_tag','player2_tag','winner_tag','w_games','l_games','recency']).to_csv(final_h2h_file)

            print("\n--- STEP 3: RUNNING PREDICTION SIMULATION ---")
            importlib.reload(MrPredictor)
            
            MrPredictor.HISTORY_FILE = cleaned_hist_file
            MrPredictor.MATCHES_FILE = final_h2h_file
            MrPredictor.TEAMS_FILE = raw_team_file 
            
            if hasattr(MrPredictor, 'run_simulation'):
                MrPredictor.run_simulation()
            else:
                print("❌ CRITICAL ERROR: 'run_simulation' function not found in MrPredictor.py!")

            print("\n✅ PROCESS COMPLETE")

        except Exception as e:
            print(f"\n❌ AN ERROR OCCURRED: {str(e)}")
            traceback.print_exc()
        finally:
            sys.stdout = original_stdout
            self.root.after(0, lambda: self.run_btn.config(state="normal"))

if __name__ == "__main__":
    root = tk.Tk()
    app = FGCPredictorApp(root)
    root.mainloop()