(ns omnipaxos-kv.core
   (:gen-class)
   (:require [clj-http.client :as http]
             [cheshire.core :as json]
             [clojure.string :as str]
             [jepsen.client :as client]
             [jepsen.tests :as tests]
             [jepsen.checker :as checker]))

 ;; --- Client bridging to Rust HTTP shim ---

 (defn- base-url
   "Default: talk to the shim on port 8011 on each Jepsen node."
   [test node]
   (let [port (or (:shim-port test) 8011)]
     (str "http://" (name node) ":" port)))

 (defn- post-json
   [url body timeout-ms]
   (http/post url {:as :json
                   :content-type :json
                   :socket-timeout timeout-ms
                   :conn-timeout timeout-ms
                   :body (json/generate-string body)}))

 (defrecord ShimClient [timeout-ms]
   client/Client
   (open! [this test node]
     (assoc this :node node :url (base-url test node)))

   (setup! [this test]
     this)

   (invoke! [this test op]
     (let [url (:url this)
           timeout (or timeout-ms 2000)]
       (try
         (case (:f op)
           :write
           (let [[k v] (:value op)
                 resp (post-json (str url "/put") {:key (str k) :value (str v)} timeout)
                 status (get-in resp [:body "status"])]
             (case status
               "ok" (assoc op :type :ok)
               "timeout" (assoc op :type :info :error :timeout)
               (assoc op :type :fail :error (or (get-in resp [:body "reason"]) status))))

           :read
           (let [k (:value op)
                 resp (post-json (str url "/get") {:key (str k)} timeout)
                 status (get-in resp [:body "status"])]
             (case status
               "ok" (assoc op :type :ok :value [k (get-in resp [:body "value"])])
               "timeout" (assoc op :type :info :error :timeout)
               (assoc op :type :fail :error (or (get-in resp [:body "reason"]) status))))

           op)

         (catch java.net.SocketTimeoutException _
           ;; Indeterminate: request may or may not have been processed.
           (assoc op :type :info :error :timeout))
         (catch java.net.ConnectException e
           (assoc op :type :info :error :connect))
         (catch Exception e
           ;; Treat unexpected transport/protocol failures as indeterminate.
           (assoc op :type :info :error (keyword "exception"))))))

   (teardown! [this test]
     this)

   (close! [this test]
     ;; Best-effort client shutdown to trigger result saving on the Rust side.
     (try
       (http/get (str (:url this) "/end")
                 {:socket-timeout 2000 :conn-timeout 2000})
       (catch Exception _))
     this))

 ;; --- Generator: mix of reads and writes ---

 (defn rw-generator
   "Infinite generator emitting a mix of :read and :write ops.
    - reads have :value key
    - writes have :value [key value]"
   [{:keys [read-ratio keys]
     :or   {read-ratio 0.5
            keys       ["x" "y" "z" "k1" "k2"]}}]
   (let [kfn (fn [] (rand-nth keys))]
     (repeatedly
       (fn []
         (if (< (rand) read-ratio)
           {:f :read  :value (kfn)}
           {:f :write :value [(kfn) (str (rand-int 1000000))]})))))

 ;; --- Local Jepsen runner (no SSH) ---
 ;;
;; Instead of Jepsen's standard SSH-based runner, we drive the HTTP shim
;; directly from a single local process using the ShimClient and rw-generator.

(defn make-test
  "Builds a local (no-SSH) test map for `run-local!`."
  [{:keys [nodes shim-port read-ratio op-count]
    :or {nodes ["127.0.0.1"]
         shim-port 8011
         read-ratio 0.5
         op-count 100}}]
   (merge
     tests/noop-test
     {:name "omnipaxos-kv-shim-local"
      :start-time (org.joda.time.DateTime/now)
      :nodes nodes
      :shim-port shim-port
      :read-ratio read-ratio
      :op-count op-count
      :client (map->ShimClient {:timeout-ms 2000})
      :checker (checker/compose
                 {:stats (checker/stats)})}))

(defn run-local!
  "Runs a simple local test without SSH, directly against the HTTP shim.
   Uses a single logical process and a fixed number of operations.
   Returns a map with :history and :results."
  [opts]
  (let [test (make-test opts)
        node (first (:nodes test))
        base-client (map->ShimClient {:timeout-ms 2000})
        c1 (client/open! base-client test node)
        c2 (client/setup! c1 test)
        history (atom [])
        gen-seq (rw-generator {:read-ratio (:read-ratio test)})
        op-count (:op-count test)]
    (loop [i 0
           ops gen-seq
           client-state c2]
      (if (>= i op-count)
        (do
          (client/teardown! client-state test)
          (client/close! client-state test)
          (let [hist @history
                results (checker/check-safe (:checker test) test hist {})]
            {:test test
             :history hist
             :results results}))
        (let [op (assoc (first ops) :process 0)
              completed (client/invoke! client-state test op)]
          (swap! history conj completed)
          (recur (inc i) (rest ops) client-state))))))

(defn -main [& args]
  (println "Starting local HTTP shim jepsen test (no SSH)...")
  (let [t (run-local! {:nodes ["127.0.0.1"]
                       :shim-port 8011
                       :read-ratio 0.2
                       :op-count 100})]
    (println "Done. Results stats:")
    (prn (:results t))))