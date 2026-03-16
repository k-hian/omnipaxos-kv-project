(ns omnipaxos-kv.core
   (:gen-class)
   (:require [clj-http.client :as http]
             [cheshire.core :as json]
             [clojure.string :as str]
             [clojure.java.io :as io]
             [jepsen.client :as client]
             [jepsen.tests :as tests]
             [jepsen.checker :as checker]
             [jepsen.history :as history]
             [jepsen.store :as store]
             [knossos.model :as model]
             [knossos.op :as op]))

 ;; --- Client bridging to Rust HTTP shim ---

 (defn- base-url [test node port]
  (str "http://" node ":" port))

 (defn- post-json
   [url body timeout-ms]
   (http/post url {:as :json
                   :content-type :json
                   :socket-timeout timeout-ms
                   :conn-timeout timeout-ms
                   :body (json/generate-string body)}))

 (defrecord ShimClient [timeout-ms port]
   client/Client
   (open! [this test node]
     (assoc this :node node :url (base-url test node port)))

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
                 status (get-in resp [:body :status])]
             (case status
               "ok" (assoc op :type :ok)
               "timeout" (assoc op :type :info :error :timeout)
               (assoc op :type :fail :error (or (get-in resp [:body :reason]) status))))

           :read
           (let [k (:value op)
                 resp (post-json (str url "/get") {:key (str k)} timeout)
                 status (get-in resp [:body :status])]
             (case status
               "ok" (assoc op :type :ok :value [k (get-in resp [:body :value])])
               "timeout" (assoc op :type :info :error :timeout)
               (assoc op :type :fail :error (or (get-in resp [:body :reason]) status))))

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

;; --- Knossos KV register model ---
;;
;; A simple key-value register modeled as a map from keys to values.
;; - initial state: {}
;; - write(k, v): store v at key k
;; - read(k): returns stored value at key k
;;
;; Operations expected:
;; - writes: {:f :write :value [k v]}
;; - reads (invoke): {:f :read :value k}
;; - reads (ok):     {:f :read :value [k v]}

(defrecord KVMap [state]
  knossos.model.Model
  (step [this op]
    (case (:f op)
      :write
      (let [[k v] (:value op)]
        (->KVMap (assoc state k v)))

      :read
      (let [val (:value op)]
        (cond
          ;; Invocation: value is just the key, don't constrain model
          (or (nil? val) (string? val))
          this

          ;; Completion: value is [k v], must match current state
          (and (vector? val)
               (= 2 (count val)))
          (let [[k v] val
                cur   (get state k)]
            (if (= cur v)
              this
              (model/inconsistent
                (str "read " (pr-str [k v])
                     " but state has " (pr-str [k cur])))))

          :else
          (model/inconsistent
            (str "unexpected read value " (pr-str val)))))

      ;; Unknown operation types leave model unchanged
      this)))

(def kv-model
  (->KVMap {}))

 ;; --- Local Jepsen runner (no SSH) ---
 ;;
;; Instead of Jepsen's standard SSH-based runner, we drive the HTTP shim
;; directly from a single local process using the ShimClient and rw-generator.

(defn make-test []
  (merge
    tests/noop-test
    {:name "omnipaxos-kv-shim-local"
     :start-time (org.joda.time.DateTime/now)
     :checker (checker/compose
                {:stats  (checker/stats)
                 :linear (checker/linearizable {:model kv-model})})}))

;; (defn run-local!
;;   "Runs a simple local test without SSH, directly against the HTTP shim.
;;    Uses a single logical process and a fixed number of operations.
;;    Returns a map with :history and :results."
;;   [opts]
;;   (let [test (make-test opts)
;;         node (first (:nodes test))
;;         base-client (map->ShimClient {:timeout-ms 2000})
;;         c1 (client/open! base-client test node)
;;         c2 (client/setup! c1 test)
;;         history (atom [])
;;         gen-seq (rw-generator {:read-ratio (:read-ratio test)})
;;         op-count (:op-count test)]
;;     (loop [i 0
;;            ops gen-seq
;;            client-state c2]
;;       (if (>= i op-count)
;;         (do
;;           (client/teardown! client-state test)
;;           (client/close! client-state test)
;;           (let [hist-vec @history
;;                 hist     (history/history hist-vec)
;;                 results  (checker/check-safe (:checker test) test hist {})
;;                 test-dir (store/path! test)
;;                 dir      (io/file test-dir)]
                
;;                 (.mkdirs dir)

;;                 (spit (str test-dir "/history.edn") (pr-str hist-vec))
;;                 (spit (str test-dir "/results.edn") (pr-str results))
;;                 (spit (str test-dir "/linear.edn") (pr-str (get results :linear)))
;;                 (spit (str test-dir "/ops.log") (clojure.string/join "\n" (map pr-str hist-vec)))

;;                 {:test test
;;                 :history hist-vec
;;                 :results results}))
;;         (let [raw-op   (first ops)
;;               f        (:f raw-op)
;;               v        (:value raw-op)

;;               invoke-op (op/invoke 0 f v)

;;               completed (client/invoke! client-state test (assoc raw-op :type :invoke))

;;               t        (:type completed)
;;               cf       (:f completed)
;;               cv       (:value completed)

;;               completion-op (case t
;;                               :fail (op/fail 0 cf cv
;;                               :info (op/info 0 cf cv)
;;                               (op/ok 0 cf cv))]

;;           (swap! history conj invoke-op)
;;           (swap! history conj completion-op)
;;           (recur (inc i) (rest ops) client-state))))))

(defn now []
  (System/nanoTime))

(defn sort-ops-by-time [hist-vec]
  (sort-by :time hist-vec))

(defn run-local-concurrent!
  [{:keys [op-count read-ratio shim-ports]}]
  (let [test (make-test)
        history (atom [])
        clients
        (map-indexed
          (fn [idx port]
            (let [c (map->ShimClient {:timeout-ms 2000 :port port})]
              [(inc idx) ;; unique process id
              (-> c
                  (assoc :node (str "127.0.0.1:" port))
                  (client/open! test "127.0.0.1")
                  (client/setup! test))]))
        shim-ports)
        ops (take op-count (rw-generator {:read-ratio read-ratio}))
        op-ch (java.util.concurrent.LinkedBlockingQueue. ops)
        threads
        (for [[pid client] clients]
          (Thread.
            (fn []
              (loop []
                (when-let [raw-op (.poll op-ch)]
                  (let [start (now) 
                        f (:f raw-op)
                        v (:value raw-op)
                        invoke-op (assoc (op/invoke pid f v) :time start)
                        completed (client/invoke! client test (assoc raw-op :type :invoke))
                        end (now)
                        t (:type completed)
                        cf (:f completed)
                        cv (:value completed)
                        completion-op (assoc 
                            (case t
                              :fail (op/fail pid cf cv)
                              :info (op/info pid cf cv)
                              (op/ok pid cf cv))
                            :time end)]
                    (swap! history into [invoke-op completion-op])
                    (recur)))))))]
    ;; start threads
    (doseq [t threads] (.start t))
    (doseq [t threads] (.join t))
    ;; teardown
    (doseq [[_ c] clients]
      (client/teardown! c test)
      (client/close! c test))
    ;; compute results
    (let [hist-vec-sorted (sort-ops-by-time @history)
          hist (history/history hist-vec-sorted)
          results  (checker/check-safe (:checker test) test hist {})
          test-dir (store/path! test)
          dir      (io/file test-dir)]
          
          (.mkdirs dir)

          (spit (str test-dir "/history.edn") (pr-str hist-vec-sorted))
          (spit (str test-dir "/results.edn") (pr-str results))
          (spit (str test-dir "/linear.edn") (pr-str (get results :linear)))
          (spit (str test-dir "/ops.log") (clojure.string/join "\n" (map pr-str hist-vec-sorted)))

          {:test test
          :history hist-vec-sorted
          :results results})))


(defn -main [& args]
  (println "Starting local HTTP shim jepsen test (no SSH)...")
  (let [t (run-local-concurrent! {:read-ratio 0.2
                                  :op-count 10000
                                  :shim-ports [8011 8012]})]
    (println "Done. Results stats:")
    (prn (:results t))
    (shutdown-agents)
    (System/exit 0)))