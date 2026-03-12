 (defproject omnipaxos-kv-jepsen "0.1.0"
   :description "Jepsen client for omnipaxos-kv HTTP shim"
   :license {:name "MIT"}
   :dependencies [[org.clojure/clojure "1.11.3"]
                  [jepsen "0.3.8"]
                  [clj-http "3.12.3"]
                  [cheshire "5.13.0"]]
   :main omnipaxos-kv.core)

