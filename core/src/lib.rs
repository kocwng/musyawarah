/*
 * Musyawarah: Raft from scratch, tested by a deterministic simulator.
 *
 * types      shared contract (messages, entries, bugs, history records)
 * rng        seeded PRNG, the only source of randomness
 * raft       one Raft node as a pure state machine (no IO, no clock)
 * sim        virtual cluster: network, crashes, partitions, clients
 * linearize  linearizability checker for the client history
 * trace      JSON trace writer for the browser replay
 * explore    bounded exhaustive exploration of small scenarios
 */
pub mod explore;
pub mod linearize;
pub mod raft;
pub mod rng;
pub mod sim;
pub mod trace;
pub mod types;

pub use types::*;
