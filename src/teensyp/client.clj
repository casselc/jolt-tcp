(ns teensyp.client
  "Opaque blocking outbound TCP connections over Jolt fiber-aware sockets.

  Same-direction operations are FIFO-serialized; one read and one write may
  proceed concurrently. Deadlines include gate queue time."
  (:import (java.net Socket InetAddress InetSocketAddress SocketTimeoutException)))

(def ^:const default-connect-timeout-ms 30000)

(def ^:private nanos-per-ms 1000000)
(def ^:private wait-quantum-ms 1000)
(def ^:private connection-marker ::connection)
(def ^:private close-fn-key ::close-fn)
(def ^:private closed-fn-key ::closed-fn)
(def ^:private info-fn-key ::info-fn)
(def ^:private send-fn-key ::send-fn)
(def ^:private receive-fn-key ::receive-fn)
(def ^:private shutdown-write-fn-key ::shutdown-write-fn)
(def ^:private gate-timeout ::gate-timeout)

(defn- invalid-ex
  [op message data]
  (ex-info (str "teensyp.client " (name op) ": " message)
           (merge {:err ::invalid
                   :teensyp.client/op op
                   :teensyp.client/kind :invalid}
                  data)))

(defn- closed-ex [op]
  (ex-info (str "teensyp.client " (name op) ": connection is closed")
           {:err ::closed
            :teensyp.client/op op
            :teensyp.client/kind :closed}))

(defn- write-shutdown-ex []
  (ex-info "teensyp.client send: the write side is shut down"
           {:err ::write-shutdown
            :teensyp.client/op :send
            :teensyp.client/kind :write-shutdown}))

(defn- timeout-ex
  [endpoint deadline last-ex]
  (ex-info "teensyp.client connect: monotonic deadline expired"
           {:err ::connect-timeout
            :teensyp.client/op :connect
            :teensyp.client/kind :timed-out
            :teensyp.client/deadline-nanos deadline
            :teensyp.client/endpoint endpoint}
           last-ex))

(defn- operation-timeout-ex
  [op deadline]
  (ex-info (str "teensyp.client " (name op)
                ": monotonic deadline expired")
           {:err ::timed-out
            :teensyp.client/op op
            :teensyp.client/kind :timed-out
            :teensyp.client/deadline-nanos deadline}))

(defn- check-slice! [op bytes off len]
  (when-not (bytes? bytes)
    (throw (invalid-ex op "expected a byte-array"
                       {:teensyp.client/value bytes})))
  (let [capacity (alength bytes)]
    (when (or (not (integer? off))
              (not (integer? len))
              (neg? off)
              (neg? len)
              (> (+ off len) capacity))
      (throw (invalid-ex op "byte-array slice is out of bounds"
                         {:teensyp.client/offset off
                          :teensyp.client/length len
                          :teensyp.client/capacity capacity})))))

(defn- remaining-ms
  "Ceiling conversion keeps a live sub-millisecond deadline from becoming a
  zero-timeout busy loop."
  [deadline now]
  (let [remaining (- deadline now)]
    (if (pos? remaining)
      (quot (+ remaining (dec nanos-per-ms)) nanos-per-ms)
      0)))

(defn- monotonic-now []
  (System/nanoTime))

(defn- deadline-expired? [deadline now-fn]
  (and deadline (>= (now-fn) deadline)))

(defn- operation-deadline
  [op opts now]
  (when-not (map? opts)
    (throw (invalid-ex op "options must be a map"
                       {:teensyp.client/options opts})))
  (let [absolute? (contains? opts :deadline-nanos)
        relative? (contains? opts :timeout-ms)]
    (when (and absolute? relative?)
      (throw (invalid-ex
               op
               "choose either :deadline-nanos or :timeout-ms"
               nil)))
    (cond
      absolute?
      (let [deadline (:deadline-nanos opts)]
        (when-not (integer? deadline)
          (throw (invalid-ex op
                             ":deadline-nanos must be an integer"
                             {:teensyp.client/deadline-nanos deadline})))
        deadline)

      relative?
      (let [timeout (:timeout-ms opts)]
        (when-not (and (integer? timeout) (not (neg? timeout)))
          (throw (invalid-ex op
                             ":timeout-ms must be a non-negative integer"
                             {:teensyp.client/timeout-ms timeout})))
        (+ now (* timeout nanos-per-ms)))

      :else nil)))

;; A promise queue gives a FIFO order that a ReentrantLock does not promise.
;; Contenders park without spinning while another read or write waits on Jolt's
;; socket readiness.
;;
;; A timed-out ticket is marked cancelled and left in the persistent queue until
;; the current owner releases. Release skips cancelled tickets atomically. This
;; makes operation deadlines include same-direction queue time without letting a
;; timed-out waiter steal ownership or wedge the next waiter.
(defn- operation-gate []
  (atom {:held? false
         :waiters clojure.lang.PersistentQueue/EMPTY}))

(defn- acquire-gate!
  ([gate]
   (acquire-gate! gate nil monotonic-now))
  ([gate deadline now-fn]
   (if (deadline-expired? deadline now-fn)
     false
     (let [ticket {:signal (promise)
                   :state (atom :waiting)}
           queued?
           (loop []
             (let [old @gate]
               (if (:held? old)
                 (if (compare-and-set! gate old
                                       (update old :waiters conj ticket))
                   true
                   (recur))
                 (if (compare-and-set! gate old (assoc old :held? true))
                   false
                   (recur)))))]
       (if-not queued?
         true
         (if-not deadline
           (do @(:signal ticket) true)
           (loop []
             (let [now (now-fn)]
               (if (>= now deadline)
                 (if (compare-and-set! (:state ticket) :waiting :cancelled)
                   false
                   ;; Release granted this ticket concurrently. Wait for its
                   ;; signal before returning ownership to the caller.
                   (do @(:signal ticket) true))
                 (let [result
                       (deref (:signal ticket)
                              (remaining-ms deadline now)
                              gate-timeout)]
                   (if (= gate-timeout result)
                     (recur)
                     true)))))))))))

(defn- release-gate! [gate]
  (loop []
    (let [old @gate
          waiters (:waiters old)]
      (when-not (:held? old)
        (throw (invalid-ex :gate "operation gate released while unheld" nil)))
      (if (seq waiters)
        (let [ticket (peek waiters)
              next-state (assoc old :waiters (pop waiters))]
          (if (compare-and-set! gate old next-state)
            (if (compare-and-set! (:state ticket) :waiting :granted)
              (deliver (:signal ticket) true)
              ;; A deadline cancelled the ticket before ownership transfer.
              ;; The gate remains held while we advance to the next waiter.
              (recur))
            (recur)))
        (when-not (compare-and-set! gate old (assoc old :held? false))
          (recur)))))
  nil)

(defn- with-gate
  ([gate f]
   (with-gate gate nil monotonic-now f))
  ([gate deadline now-fn f]
   (if-not (acquire-gate! gate deadline now-fn)
     gate-timeout
     (try
       (if (deadline-expired? deadline now-fn)
         gate-timeout
         (f))
       (finally (release-gate! gate))))))


(defn- ensure-open! [lifecycle op]
  (when-not (= :open (:phase @lifecycle))
    (throw (closed-ex op))))

(defn- begin-close! [lifecycle]
  (loop []
    (let [old @lifecycle]
      (if-not (= :open (:phase old))
        false
        (if (compare-and-set! lifecycle old (assoc old :phase :closing))
          true
          (recur))))))


(defn- deadline-for [opts now]
  (let [absolute? (contains? opts :deadline-nanos)
        relative? (contains? opts :connect-timeout-ms)]
    (when (and absolute? relative?)
      (throw (invalid-ex
               :connect
               "choose either :deadline-nanos or :connect-timeout-ms"
               nil)))
    (if absolute?
      (let [deadline (:deadline-nanos opts)]
        (when-not (integer? deadline)
          (throw (invalid-ex :connect
                             ":deadline-nanos must be an integer"
                             {:teensyp.client/deadline-nanos deadline})))
        deadline)
      (let [timeout (if relative?
                      (:connect-timeout-ms opts)
                      default-connect-timeout-ms)]
        (cond
          (and relative? (nil? timeout))
          nil

          (and (integer? timeout) (not (neg? timeout)))
          (+ now (* timeout nanos-per-ms))

          :else
          (throw (invalid-ex
                   :connect
                   ":connect-timeout-ms must be nil or a non-negative integer"
                   {:teensyp.client/connect-timeout-ms timeout})))))))

(defn- socket-endpoint [address port]
  (let [host (.getHostAddress address)]
    {:host host :port port :family (if (and host (.contains host ":")) :ipv6 :ipv4)}))

(defn- dial-socket!
  "Resolve once, then give every address the remainder of one deadline.
  Socket.connect uses Jolt's fiber-aware readiness wait on a fiber."
  [endpoint opts deadline]
  (let [host (or (:jolt.net/host endpoint) (:host endpoint))
        port (or (:jolt.net/port endpoint) (:port endpoint))]
    (when-not (and (string? host) (integer? port) (<= 0 port 65535))
      (throw (invalid-ex :connect "expected a host and TCP port"
                         {:teensyp.client/endpoint endpoint})))
    (when (deadline-expired? deadline monotonic-now)
      (throw (timeout-ex endpoint deadline nil)))
    (let [addresses (seq (InetAddress/getAllByName host))]
      (when (deadline-expired? deadline monotonic-now)
        (throw (timeout-ex endpoint deadline nil)))
      (when-not addresses
        (throw (invalid-ex :connect "endpoint resolved to no addresses"
                           {:teensyp.client/endpoint endpoint})))
      (loop [[address & more] addresses last-error nil]
        (when (deadline-expired? deadline monotonic-now)
          (throw (timeout-ex endpoint deadline last-error)))
        (let [socket (Socket.)
              result (try
                       (when (contains? opts :no-delay?)
                         (.setTcpNoDelay socket (boolean (:no-delay? opts))))
                       (when-let [n (:recv-buffer-size opts)]
                         (.setReceiveBufferSize socket (int n)))
                       (let [remaining (when deadline
                                         (remaining-ms deadline (monotonic-now)))
                             timeout (if remaining (int (max 1 remaining)) 0)]
                         (.connect socket (InetSocketAddress. address (int port)) timeout))
                       {:socket socket}
                       (catch :default e
                         (try (.close socket) (catch :default _ nil))
                         {:error e}))]
          (if-let [s (:socket result)]
            (if (deadline-expired? deadline monotonic-now)
              (do (.close s) (throw (timeout-ex endpoint deadline last-error)))
              s)
            (if (seq more)
              (recur more (:error result))
              (throw (if (deadline-expired? deadline monotonic-now)
                       (timeout-ex endpoint deadline (:error result))
                       (:error result))))))))))

(defn- build-socket-connection! [^Socket socket]
  (let [local-address (socket-endpoint (.getLocalAddress socket) (.getLocalPort socket))
        remote-address (socket-endpoint (.getInetAddress socket) (.getPort socket))
        lifecycle (atom {:phase :open :read-eof? false :write-shutdown? false})
        read-gate (operation-gate)
        write-gate (operation-gate)
        input (.getInputStream socket)
        output (.getOutputStream socket)
        ensure! (fn [op] (ensure-open! lifecycle op))
        timeout! (fn [op deadline]
                   (ensure! op)
                   (throw (operation-timeout-ex op deadline)))
        close-fn (fn []
                   (if (begin-close! lifecycle)
                     (do
                       (try (.close socket)
                            (finally (swap! lifecycle assoc :phase :closed)))
                       true)
                     false))
        send-fn
        (fn [src off len deadline]
          (check-slice! :send src off len)
          (ensure! :send)
          (when (:write-shutdown? @lifecycle) (throw (write-shutdown-ex)))
          (when (and deadline (deadline-expired? deadline monotonic-now))
            (timeout! :send deadline))
          (if (zero? len)
            nil
            (let [result
                  (with-gate write-gate deadline monotonic-now
                    (fn []
                      (ensure! :send)
                      (when (:write-shutdown? @lifecycle) (throw (write-shutdown-ex)))
                      (let [completed (promise)
                            watchdog
                            (when deadline
                              (future
                                (let [ms (remaining-ms deadline (monotonic-now))]
                                  (when (pos? ms) (Thread/sleep (long ms)))
                                  (when-not (realized? completed)
                                    ;; Jolt has no per-write SO_SNDTIMEO API. A
                                    ;; timed-out write retires the connection so
                                    ;; it cannot later emit bytes out of order.
                                    (close-fn)))))]
                        (try
                          (.write output src (int off) (int len))
                          (when (and deadline (deadline-expired? deadline monotonic-now))
                            (timeout! :send deadline))
                          nil
                          (catch :default e
                            (if (and deadline (deadline-expired? deadline monotonic-now))
                              (throw (operation-timeout-ex :send deadline))
                              (throw e)))
                          (finally
                            (deliver completed true)
                            (when watchdog (future-cancel watchdog)))))))]
              (if (= gate-timeout result) (timeout! :send deadline) result))))
        receive-fn
        (fn [dest off len deadline]
          (check-slice! :receive dest off len)
          (ensure! :receive)
          (cond
            (zero? len) 0
            (:read-eof? @lifecycle) nil
            :else
            (let [result
                  (with-gate read-gate deadline monotonic-now
                    (fn []
                      (ensure! :receive)
                      (if (:read-eof? @lifecycle)
                        nil
                        (let [remaining (when deadline
                                          (remaining-ms deadline (monotonic-now)))]
                          (when (and deadline (zero? remaining))
                            (timeout! :receive deadline))
                          (.setSoTimeout socket (int (or remaining 0)))
                          (try
                            (let [n (.read input dest (int off) (int len))]
                              (if (neg? n)
                                (do (swap! lifecycle assoc :read-eof? true) nil)
                                n))
                            (catch SocketTimeoutException _
                              (timeout! :receive deadline)))))))]
              (if (= gate-timeout result) (timeout! :receive deadline) result))))
        shutdown-fn
        (fn []
          (with-gate write-gate
            (fn []
              (ensure! :shutdown-write)
              (if (:write-shutdown? @lifecycle)
                false
                (do (.shutdownOutput socket)
                    (swap! lifecycle assoc :write-shutdown? true)
                    true)))))
        info-fn
        (fn []
          (let [state @lifecycle]
            {:local-address local-address
             :remote-address remote-address
             :state (:phase state)
             :closed? (not= :open (:phase state))
             :read-eof? (:read-eof? state)
             :write-shutdown? (:write-shutdown? state)}))]
    {connection-marker true
     :local-address local-address
     :remote-address remote-address
     close-fn-key close-fn
     closed-fn-key #(not= :open (:phase @lifecycle))
     info-fn-key info-fn
     send-fn-key send-fn
     receive-fn-key receive-fn
     shutdown-write-fn-key shutdown-fn
     :close (fn [] (close-fn) nil)}))

(defn connect-endpoint
  "Connect to a host/port endpoint and return an opaque blocking connection.

  Socket options (for example `:no-delay?` and
  `:recv-buffer-size`) pass through. Deadline policy is either
  `:connect-timeout-ms` (default 30000), explicit
  `:connect-timeout-ms nil` for an unbounded connect, or an absolute
  `:deadline-nanos` in `System/nanoTime` units. A bounded timeout
  covers resolution and every resolver candidate; it is never restarted
  between candidates."
  ([endpoint] (connect-endpoint endpoint {}))
  ([endpoint opts]
   (let [deadline (deadline-for opts (monotonic-now))
         socket-opts (dissoc opts :connect-timeout-ms :deadline-nanos)]
     (build-socket-connection! (dial-socket! endpoint socket-opts deadline)))))

(defn connect
  "Connect to host and port. See [[connect-endpoint]] for options."
  ([host port] (connect host port {}))
  ([host port opts]
   (connect-endpoint {:host host :port port} opts)))

(defn connection? [x]
  (and (map? x) (true? (get x connection-marker))))

(defn- require-connection! [connection op]
  (when-not (connection? connection)
    (throw (invalid-ex op "expected a teensyp.client connection"
                       {:teensyp.client/value connection})))
  connection)

(defn send-all!
  "Block until every byte in the source slice has been written.

  Options are either relative `:timeout-ms` or absolute `:deadline-nanos`
  (mutually exclusive); omitting both is unbounded. The monotonic deadline
  begins at API entry and includes FIFO same-direction gate queue time. A reader
  may run concurrently."
  ([connection src]
   (send-all! connection src {}))
  ([connection src opts]
   (send-all! connection src 0 (if (bytes? src) (alength src) 0) opts))
  ([connection src off len]
   (send-all! connection src off len {}))
  ([connection src off len opts]
   (require-connection! connection :send)
   (let [deadline (operation-deadline :send opts (monotonic-now))]
     ((get connection send-fn-key) src off len deadline))))

(defn receive-into!
  "Block for one read into dest[off,off+len). Returns a positive count, 0 for a
  zero-length request, or nil at EOF. Same-direction reads are FIFO-serialized;
  a writer may run concurrently.

  Options are either relative `:timeout-ms` or absolute `:deadline-nanos`
  (mutually exclusive); omitting both is unbounded. The monotonic deadline
  begins at API entry and includes FIFO gate queue time."
  ([connection dest off len]
   (receive-into! connection dest off len {}))
  ([connection dest off len opts]
   (require-connection! connection :receive)
   (let [deadline (operation-deadline :receive opts (monotonic-now))]
     ((get connection receive-fn-key) dest off len deadline))))

(defn receive-at-most!
  "Block for and return at most `max-bytes` in a new byte-array, or nil at EOF.
  Accepts the same optional deadline map as [[receive-into!]]."
  ([connection max-bytes]
   (receive-at-most! connection max-bytes {}))
  ([connection max-bytes opts]
   (require-connection! connection :receive)
   ;; Compute before allocation so relative time includes all API-side work.
   (let [deadline (operation-deadline :receive opts (monotonic-now))]
     (when-not (and (integer? max-bytes) (not (neg? max-bytes)))
       (throw (invalid-ex :receive
                          "max-bytes must be a non-negative integer"
                          {:teensyp.client/max-bytes max-bytes})))
     (let [dest (byte-array max-bytes)
           n ((get connection receive-fn-key) dest 0 max-bytes deadline)]
       (cond
         (nil? n) nil
         (= n max-bytes) dest
         :else (java.util.Arrays/copyOfRange dest 0 (int n)))))))

(defn shutdown-write!
  "Half-close the write side while retaining the readable side. Returns true
  for the first successful half-close and false when already half-closed."
  [connection]
  (require-connection! connection :shutdown-write)
  ((get connection shutdown-write-fn-key)))

(defn close!
  "Close the owned socket. Idempotent: returns true only
  for the call that began close."
  [connection]
  (require-connection! connection :close)
  ((get connection close-fn-key)))

(defn closed?
  "True as soon as close begins."
  [connection]
  (require-connection! connection :closed?)
  ((get connection closed-fn-key)))

(defn connection-info
  "Return transport-neutral endpoint and lifecycle data. No socket or native
  descriptor is exposed."
  [connection]
  (require-connection! connection :connection-info)
  ((get connection info-fn-key)))
