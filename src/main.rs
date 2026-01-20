use std::collections::HashMap;
use std::error::Error;
use std::fs::File;
use std::io::{self, BufReader};
use serde::Deserialize;
use strsim::jaro_winkler;

// ===================================================================================
// 1. Data Structures
// ===================================================================================

/// Represents a generic transaction record normalized from CSV
#[derive(Debug, Deserialize, Clone)]
struct TransactionRecord {
    id: String,
    date: String, 
    amount: f64,
    description: String,
}

/// Configuration injected from JSON 
#[derive(Debug, Deserialize)]
struct ReconcileConfig {
    job_id: String,
    tolerance_days: i64,
    similarity_threshold: f64,
}

// ===================================================================================
// 2. The Engine
// ===================================================================================

struct ReconciliationEngine {
    config: ReconcileConfig,
    // "Lookup Cache": In-memory map for the smaller dataset.
    // Key: Transaction ID (Exact Match)
    lookup_table: HashMap<String, TransactionRecord>,
}

impl ReconciliationEngine {
    pub fn new(config: ReconcileConfig) -> Self {
        Self {
            config,
            lookup_table: HashMap::new(),
        }
    }

    /// Load the "Truth" (Internal DB) into the Lookup Table.
    pub fn load_primary_source(&mut self, file_path: &str) -> Result<(), Box<dyn Error>> {
        let file = File::open(file_path)?;
        let reader = BufReader::with_capacity(64 * 1024, file); // 64KB Buffer
        let mut csv_rdr = csv::Reader::from_reader(reader);

        for result in csv_rdr.deserialize() {
            let record: TransactionRecord = result?;
            self.lookup_table.insert(record.id.clone(), record);
        }
        println!("Loaded {} records into memory.", self.lookup_table.len());
        Ok(())
    }

    /// Stream the "Target" (Bank CSV) and reconcile line-by-line.
    pub fn stream_and_reconcile(&self, file_path_b: &str) -> Result<(), Box<dyn Error>> {
        let file = File::open(file_path_b)?;
        let reader = BufReader::with_capacity(64 * 1024, file);
        let mut csv_rdr = csv::Reader::from_reader(reader);

        // Prepare Output Streams (buffered writers)
        let mut matched_wtr = csv::Writer::from_path("matched.csv")?;
        let mut unmatched_wtr = csv::Writer::from_path("unmatched.csv")?;

        // ---------------------------------------------------------
        // THE "ZERO-RAM" LOOP
        // ---------------------------------------------------------
        for result in csv_rdr.deserialize() {
            let record_b: TransactionRecord = result?;
            
            if let Some(match_found) = self.find_match(&record_b) {
                // We found a match! Write to "Matched" output.
                matched_wtr.serialize((&match_found, &record_b))?;
            } else {
                // No match found. Write to "Unmatched".
                unmatched_wtr.serialize(&record_b)?;
            }
        }
        
        matched_wtr.flush()?;
        unmatched_wtr.flush()?;
        Ok(())
    }

    /// Logic for matching: Exact ID -> Fuzzy Fallback
    fn find_match(&self, target: &TransactionRecord) -> Option<&TransactionRecord> {
        // 1. Try Exact Match (O(1))
        if let Some(record) = self.lookup_table.get(&target.id) {
            return Some(record);
        }

        // 2. Fuzzy Match (Expensive Constraint)
        // Optimization: In a real scenario, scan only relevant candidates (e.g. same Amount).
        // For this skeleton, we will iterate ONLY if the lookup table isn't massive, 
        // OR we rely on a secondary index. 
        // NOTE: Iterating the whole map is O(N) per row, which is O(N*M) total. Slow.
        // We will enable this only for demonstration of the logic.
        
        // Let's assume we have a threshold of 0.85
        /*
        for candidate in self.lookup_table.values() {
             // Constraint: Amounts must be close to proceed to fuzzy text
             if (candidate.amount - target.amount).abs() < 0.01 {
                 let score = jaro_winkler(&candidate.description, &target.description);
                 if score > self.config.similarity_threshold {
                     return Some(candidate);
                 }
             }
        }
        */

        None
    }
}

// ===================================================================================
// 3. CLI Entrypoint
// ===================================================================================

fn main() -> Result<(), Box<dyn Error>> {
    // 1. Setup Config (Mock)
    let config = ReconcileConfig {
        job_id: "JOB_123".to_string(),
        tolerance_days: 1,
        similarity_threshold: 0.85, 
    };

    println!("Starting ReconStream Engine...");
    let mut engine = ReconciliationEngine::new(config);

    // 2. Build Phase
    // Check if files exist before running to avoid panic in skeleton
    if std::path::Path::new("internal_db.csv").exists() {
        println!("Step 1: Loading Internal Records...");
        engine.load_primary_source("internal_db.csv")?;
    } else {
        println!("Warning: 'internal_db.csv' not found. Skipping load.");
    }

    // 3. Probe Phase
    if std::path::Path::new("bank_statement.csv").exists() {
        println!("Step 2: Streaming Bank Records...");
        engine.stream_and_reconcile("bank_statement.csv")?;
    } else {
        println!("Warning: 'bank_statement.csv' not found. Skipping stream.");
    }

    println!("Reconciliation Complete.");
    Ok(())
}
