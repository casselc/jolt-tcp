(ns teensyp.fiber-test
  "Public-contract tests for Jolt's fiber-backed TCP transport."
  (:require [clojure.test :refer [deftest is run-tests]]
            [jolt.fibers :as fib]
            [teensyp.buffer :as buf]
            [teensyp.client :as client]
            [teensyp.server :as tcp]
            [teensyp.buffer-property-test]
            [teensyp.server-property-test])
  (:import (java.net InetSocketAddress Socket)))

(defn- utf8 [s] (.getBytes ^String s "UTF-8"))
(defn- text [b] (when b (String. ^bytes b "UTF-8")))
(defn- wait! [p]
  (let [v (deref p 3000 ::timeout)]
    (when (= ::timeout v)
      (throw (ex-info "TCP contract wait timed out" {})))
    v))

(defn- echo-handler
  ([_socket] nil)
  ([state socket b]
   (when (pos? (buf/remaining b))
     (tcp/write socket (buf/wrap (buf/get-bytes! b (buf/remaining b)))))
   (when (tcp/peer-eof-notified? socket)
     (tcp/close socket))
   state)
  ([_state _exception] nil))

(deftest echo-half-close-and-endpoints
  (let [accepted (promise)
        handler (fn
                  ([socket] (deliver accepted (tcp/socket-info socket)) nil)
                  ([state socket b] (echo-handler state socket b))
                  ([state exception] (echo-handler state exception)))
        server (tcp/run-server :port 0 :backlog 7 :handler handler)
        conn (client/connect "127.0.0.1" (:port server)
                             {:connect-timeout-ms 2000})]
    (try
      (is (= :fiber (:engine server)))
      (is (= (:port server)
             (get-in (client/connection-info conn) [:remote-address :port])))
      (is (= (:remote-address (client/connection-info conn))
             (:local-address (wait! accepted))))
      (is (= (:local-address (client/connection-info conn))
             (:remote-address (wait! accepted))))
      (is (not (contains? (client/connection-info conn) :fd)))
      (client/send-all! conn (utf8 "ping") {:timeout-ms 2000})
      (is (= "ping" (text (client/receive-at-most! conn 4 {:timeout-ms 2000}))))
      (is (true? (client/shutdown-write! conn)))
      (is (false? (client/shutdown-write! conn)))
      (is (nil? (client/receive-at-most! conn 1 {:timeout-ms 2000})))
      (is (true? (:read-eof? (client/connection-info conn))))
      (finally
        (client/close! conn)
        (tcp/stop-server server)))))

(deftest backlog-must-be-positive
  (let [error (try
                (tcp/run-server :port 0 :backlog 0 :handler echo-handler)
                nil
                (catch :default e e))]
    (is (some? error))
    (is (.contains (.getMessage error) ":backlog must be a positive int"))))

(deftest write-completion-and-close-callbacks
  (let [written (promise)
        closed-first (promise)
        closed-second (promise)
        close-count (atom 0)
        server (tcp/run-server
                 :port 0
                 :handler
                 (fn
                   ([socket]
                    (let [outcome (tcp/write-completion socket (buf/wrap (utf8 "one")))]
                      (tcp/write socket (buf/wrap (utf8 "two"))
                                 #(deliver written true))
                      (tcp/close socket #(do (swap! close-count inc)
                                             (deliver closed-first true)))
                      (tcp/close socket #(do (swap! close-count inc)
                                             (deliver closed-second true)))
                      outcome))
                   ([state _socket _buffer] state)
                   ([state _exception]
                    (is (= :written (:status (wait! state)))))))
        conn (client/connect "127.0.0.1" (:port server))]
    (try
      (is (= "onetwo"
             (loop [acc ""]
               (if-let [chunk (client/receive-at-most! conn 6
                                                        {:timeout-ms 2000})]
                 (recur (str acc (text chunk)))
                 acc))))
      (is (true? (wait! written)))
      (is (true? (wait! closed-first)))
      (is (true? (wait! closed-second)))
      (is (= 2 @close-count))
      (finally
        (client/close! conn)
        (tcp/stop-server server)))))

(deftest opt-in-fiber-handler-dispatch
  (let [seen (atom [])
        closed (promise)
        record! (fn [kind]
                  (swap! seen conj [kind (fib/current-fiber)
                                    (fib/pool-of (fib/current-fiber))]))
        server (tcp/run-server
                 :port 0 :handler-dispatch :fiber :pool-size 2
                 :handler (fn
                            ([socket] (record! :accept) nil)
                            ([state socket b]
                             (record! :read)
                             (when (pos? (buf/remaining b))
                               (tcp/write socket (buf/wrap
                                                   (buf/get-bytes! b (buf/remaining b)))))
                             (when (tcp/peer-eof-notified? socket)
                               (tcp/close socket))
                             state)
                            ([_state _exception]
                             (record! :close)
                             (deliver closed true))))
        conn (client/connect "127.0.0.1" (:port server))]
    (try
      (client/send-all! conn (utf8 "fiber") {:timeout-ms 2000})
      (is (= "fiber" (text (client/receive-at-most! conn 5
                                                     {:timeout-ms 2000}))))
      (client/shutdown-write! conn)
      (is (nil? (client/receive-at-most! conn 1 {:timeout-ms 2000})))
      (is (true? (wait! closed)))
      (is (= :accept (ffirst @seen)))
      (is (= :close (first (last @seen))))
      (is (some #(= :read (first %)) @seen))
      (is (every? (fn [[_ fiber pool]]
                    (and (fib/fiber? fiber)
                         (identical? pool (get-in server [:srv :handler-pool]))))
                  @seen))
      (finally
        (client/close! conn)
        (tcp/stop-server server)))))

(deftest fiber-dispatch-rejects-supplied-executor
  (let [error (try
                (tcp/run-server :port 0 :handler-dispatch :fiber
                                :executor (Object.)
                                :handler (fn ([_socket] nil)
                                             ([state _socket _buffer] state)
                                             ([_state _exception] nil)))
                nil
                (catch :default e e))]
    (is (= ::tcp/fiber-dispatch-with-executor (:err (ex-data error))))))

(deftest write-uses-the-buffer-slice
  (let [payload (doto (buf/wrap (utf8 "xxsliceYY"))
                  (buf/set-position! 2)
                  (buf/set-limit! 7))
        outcome (promise)]
    (with-redefs [buf/get-bytes!
                  (fn [& _] (throw (ex-info "writer copied bytes" {})))]
      (let [server (tcp/run-server
                     :port 0
                     :handler (fn
                                ([socket]
                                 (deliver outcome (tcp/write-completion socket payload))
                                 (tcp/close socket)
                                 nil)
                                ([state _socket _buffer] state)
                                ([_state _exception] nil)))
            conn (client/connect "127.0.0.1" (:port server))]
        (try
          (is (= "slice" (text (client/receive-at-most! conn 5
                                                         {:timeout-ms 2000}))))
          (is (= :written (:status (wait! (wait! outcome)))))
          (is (= 7 (buf/position payload)))
          (finally (client/close! conn) (tcp/stop-server server)))))))

(deftest sampled-write-diagnostic-is-ordered-and-bounded
  (let [first-result (promise)
        second-result (promise)
        server (tcp/run-server
                 :port 0 :write-diagnostics? true
                 :handler
                 (fn
                   ([socket]
                    (tcp/write socket (buf/wrap (utf8 "prior")))
                    (let [first-marker (tcp/begin-write-diagnostic! socket)]
                      (tcp/write socket (buf/wrap (utf8 "sample")))
                      (tcp/end-write-diagnostic! socket first-marker
                                                 #(deliver first-result %)))
                    (wait! first-result)
                    (tcp/write socket (buf/wrap (utf8 "middle")))
                    (let [second-marker (tcp/begin-write-diagnostic! socket)]
                      (tcp/write socket (buf/wrap (utf8 "next")))
                      (tcp/end-write-diagnostic! socket second-marker
                                                 #(deliver second-result %)))
                    (tcp/close socket)
                    nil)
                   ([state _socket _buffer] state)
                   ([_state _exception] nil)))
        conn (client/connect "127.0.0.1" (:port server))]
    (try
      (is (= "priorsamplemiddlenext"
             (loop [acc ""]
               (if-let [chunk (client/receive-at-most! conn 21 {:timeout-ms 2000})]
                 (recur (str acc (text chunk)))
                 acc))))
      (let [first (wait! first-result)
            second (wait! second-result)]
        (is (= [:written :written] [(:status first) (:status second)]))
        (is (= [1 1] [(:write-count first) (:write-count second)]))
        (is (= [6 4] [(:bytes first) (:bytes second)]))
        (doseq [result [first second]
                field [:start-marker-wait-ns :write-queue-wait-ns
                       :first-write-queue-wait-ns :native-write-ns
                       :end-marker-wait-ns :callback-schedule-ns
                       :last-write-to-callback-ns]]
          (is (<= 0 (get result field)))))
      (finally (client/close! conn) (tcp/stop-server server)))))

(deftest write-diagnostics-disabled-by-default
  (let [accepted (promise)
        server (tcp/run-server
                 :port 0
                 :handler (fn ([socket]
                                (deliver accepted
                                         (tcp/begin-write-diagnostic! socket))
                                (tcp/close socket)
                                nil)
                              ([state _socket _buffer] state)
                              ([_state _exception] nil)))
        conn (client/connect "127.0.0.1" (:port server))]
    (try
      (is (nil? (wait! accepted)))
      (finally (client/close! conn) (tcp/stop-server server)))))

(deftest diagnostic-markers-bypass-data-cap-and-abort-on-close
  (let [result (promise)
        rejection (promise)
        server (tcp/run-server
                 :port 0 :write-diagnostics? true :write-queue-size 0
                 :handler
                 (fn
                   ([socket]
                    (let [marker (tcp/begin-write-diagnostic! socket)]
                      (is (nil? (tcp/begin-write-diagnostic! socket)))
                      (tcp/end-write-diagnostic! socket marker
                                                 #(deliver result %)))
                    ;; Wait for retirement of the first marker before starting
                    ;; a second one; the callback is asynchronous.
                    (wait! result)
                    (let [marker (tcp/begin-write-diagnostic! socket)]
                      (tcp/close socket)
                      (deliver rejection
                               (try (tcp/end-write-diagnostic!
                                     socket marker (fn [_] nil))
                                    nil
                                    (catch :default e e))))
                    nil)
                   ([state _socket _buffer] state)
                   ([_state _exception] nil)))
        conn (client/connect "127.0.0.1" (:port server))]
    (try
      (is (= :written (:status (wait! result))))
      (is (= 0 (:write-count (wait! result))))
      (is (= :teensyp.server/socket-closed
             (:err (ex-data (wait! rejection)))))
      (finally (client/close! conn) (tcp/stop-server server)))))

(deftest client-deadlines-and-idempotent-close
  (let [server (tcp/run-server :port 0 :handler echo-handler)
        conn (client/connect "127.0.0.1" (:port server))]
    (try
      (doseq [[op f] [[:send #(client/send-all! conn (utf8 "x")
                                             {:deadline-nanos 0})]
                      [:receive #(client/receive-at-most! conn 1
                                                          {:deadline-nanos 0})]]]
        (let [e (try (f) nil (catch :default e e))]
          (is (= :teensyp.client/timed-out (:err (ex-data e))))
          (is (= op (:teensyp.client/op (ex-data e))))))
      (is (true? (client/close! conn)))
      (is (false? (client/close! conn)))
      (finally
        (client/close! conn)
        (tcp/stop-server server)))))

(deftest stop-retires-open-connections
  (let [accepted (promise)
        closed (promise)
        server (tcp/run-server
                 :port 0
                 :handler (fn ([_socket] (deliver accepted true) nil)
                              ([state _socket _buffer] state)
                              ([_state _exception] (deliver closed true))))
        conn (client/connect "127.0.0.1" (:port server))]
    (try
      (is (true? (wait! accepted)))
      (tcp/stop-server server)
      (is (true? (wait! closed)))
      (is (empty? @(get-in server [:srv :conns])))
      (is (true? (realized? (:stopped server))))
      (tcp/stop-server server)
      (finally (client/close! conn)))))

(deftest queue-admission-rejection-preserves-server
  (let [byte-error (promise)
        server (tcp/run-server
                 :port 0 :write-buffer-size 2
                 :handler
                 (fn
                   ([socket]
                    (deliver byte-error
                             (try (tcp/write socket (buf/wrap (utf8 "too")))
                                  nil
                                  (catch :default e e)))
                    (tcp/write socket (buf/wrap (utf8 "ok")))
                    (tcp/close socket)
                    nil)
                   ([state _socket _buffer] state)
                   ([_state _exception] nil)))
        conn (client/connect "127.0.0.1" (:port server))]
    (try
      (is (= :teensyp.server/write-queue-over-capacity
             (:err (ex-data (wait! byte-error)))))
      (is (= "ok" (text (client/receive-at-most! conn 2 {:timeout-ms 2000}))))
      (is (nil? (client/receive-at-most! conn 1 {:timeout-ms 2000})))
      (finally (client/close! conn) (tcp/stop-server server))))
  (let [entry-error (promise)
        server (tcp/run-server
                 :port 0 :write-queue-size 0
                 :handler
                 (fn
                   ([socket]
                    (deliver entry-error
                             (try (tcp/write socket (buf/wrap (utf8 "x")))
                                  nil
                                  (catch :default e e)))
                    (tcp/close socket)
                    nil)
                   ([state _socket _buffer] state)
                   ([_state _exception] nil)))
        conn (client/connect "127.0.0.1" (:port server))]
    (try
      (is (= :teensyp.server/write-queue-full
             (:err (ex-data (wait! entry-error)))))
      (is (nil? (client/receive-at-most! conn 1 {:timeout-ms 2000})))
      (finally (client/close! conn) (tcp/stop-server server)))))

(deftest native-reset-settles-accepted-writes
  (let [outcomes (promise)
        server (tcp/run-server
                 :port 0
                 :write-buffer-size (* 8 1024 1024)
                 :error-logger (fn [_] nil)
                 :handler
                 (fn
                   ([socket]
                    (let [payload (byte-array (* 2 1024 1024))
                          a (tcp/write-completion socket (buf/wrap payload))
                          b (tcp/write-completion socket (buf/wrap payload))]
                      (deliver outcomes [a b])
                      (tcp/close socket))
                    nil)
                   ([state _socket _buffer] state)
                   ([_state _exception] nil)))
        raw (doto (Socket.)
              (.setReceiveBufferSize 4096)
              (.connect (InetSocketAddress. "127.0.0.1" (:port server))))]
    (try
      ;; Let admission finish before resetting so both completions exist.
      ;; The small receive window and lack of reads keep a write in flight.
      (let [admitted (wait! outcomes)]
        (.setSoLinger raw true 0)
        (.close raw)
        (let [settled (mapv wait! admitted)]
          (is (= 2 (count settled)))
          (is (every? #{:written :failed} (map :status settled)))
          (is (some #{:failed} (map :status settled)))))
      (finally
        (try (.close raw) (catch :default _ nil))
        (tcp/stop-server server)))))

(deftest stop-waits-for-borrowed-callbacks
  (let [hold (promise)
        callback-started (promise)
        callback-finished (promise)
        cb-ex (java.util.concurrent.Executors/newFixedThreadPool 1)
        server (tcp/run-server
                 :port 0 :stop-timeout-ms 100 :callback-executor cb-ex
                 :handler
                 (fn
                   ([socket]
                    (tcp/write socket (buf/wrap (utf8 "x"))
                               #(do (deliver callback-started true)
                                    @hold
                                    (deliver callback-finished true)))
                    (tcp/close socket)
                    nil)
                   ([state _socket _buffer] state)
                   ([_state _exception] nil)))
        conn (client/connect "127.0.0.1" (:port server))]
    (try
      (is (= "x" (text (client/receive-at-most! conn 1 {:timeout-ms 2000}))))
      (is (true? (wait! callback-started)))
      (let [e (try (tcp/stop-server server) nil (catch :default e e))]
        (is (= :teensyp.server/stop-timeout (:err (ex-data e)))))
      (is (false? (realized? callback-finished)))
      (deliver hold true)
      (tcp/stop-server server)
      (is (true? (wait! callback-finished)))
      (is (false? (.isShutdown cb-ex)))
      (finally
        (deliver hold true)
        (client/close! conn)
        (tcp/stop-server server)
        (.shutdown cb-ex)))))

(deftest connection-cap-rejects-excess
  (let [server (tcp/run-server :port 0 :handler echo-handler
                               :max-connections 1)
        first (client/connect "127.0.0.1" (:port server))]
    (try
      (loop [n 0]
        (when (and (< n 100)
                   (empty? @(get-in server [:srv :conns])))
          (Thread/sleep 10)
          (recur (inc n))))
      (is (= 1 (count @(get-in server [:srv :conns]))))
      (let [second (client/connect "127.0.0.1" (:port server))]
        (try
          (is (nil? (client/receive-at-most! second 1 {:timeout-ms 2000})))
          (is (= 1 (count @(get-in server [:srv :conns]))))
          (finally (client/close! second))))
      (client/send-all! first (utf8 "a") {:timeout-ms 2000})
      (is (= "a" (text (client/receive-at-most! first 1 {:timeout-ms 2000}))))
      (finally (client/close! first) (tcp/stop-server server)))))

(defn -main [& _]
  (let [a (run-tests 'teensyp.fiber-test
                     'teensyp.buffer-property-test)
        p (teensyp.server-property-test/run-properties!)
        failed (+ (:fail a) (:error a) p)]
    (println "TCP suite:" (:test a) "tests," (:pass a) "assertions passed,"
             failed "failures")
    (System/exit (if (zero? failed) 0 1))))
