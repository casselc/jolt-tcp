(ns teensyp.server
  "Teensyp-compatible TCP server over Jolt's fiber-aware sockets.

  A handler has accept, read, and close arities. Each connection's calls are
  serial; writes are queued with bounded byte and entry admission, and an
  independent writer fiber settles outcome-bearing completions."
  (:require [jolt.fibers :as fib]
            [teensyp.buffer :as buf]
            [teensyp.concurrent :refer [with-lock]])
  (:import (java.net ServerSocket InetSocketAddress SocketTimeoutException)
           (java.util.concurrent Executors TimeUnit)
           (java.util.concurrent.locks ReentrantLock)))

(def ^:const CLOSED 0x04)
(def ^:const EOF 0x20)
(def ^:const EOF-SEEN 0x40)
(def ^:private no-bytes (byte-array 0))

(declare report-error)

(defn- execute! [executor f]
  (when (try (true? (.isShutdown executor))
             (catch :default _ false))
    (throw (ex-info "ExecutorService is shut down"
                    {:err ::executor-shutdown})))
  (.execute executor f))

(defn- task-tracker [] (atom #{}))

(defn- submit-callback [srv f]
  (let [done (promise)
        tracker (:callback-tasks srv)
        run (fn []
              (try (f)
                   (catch :default e (report-error srv e))
                   (finally
                     (deliver done true)
                     (swap! tracker disj done))))]
    (swap! tracker conj done)
    (try (execute! (:callback-executor srv) run)
         (catch :default e
           (report-error srv e)
           (run)))
    done))

(defn- default-error-logger [e]
  (binding [*out* *err*] (prn e)))

(defn- report-error [srv e]
  (try ((get-in srv [:opts :error-logger]) e)
       (catch :default _ nil)))

(defn- ex-write-queue-full []
  (ex-info "Write queue full" {:err ::write-queue-full}))

(defn- ex-write-queue-over-capacity []
  (ex-info "Write queue over capacity" {:err ::write-queue-over-capacity}))

(defn- shutdown-and-await! [executor]
  (.shutdown executor)
  (loop []
    (when-not (.isTerminated executor)
      (.awaitTermination executor 100 TimeUnit/MILLISECONDS)
      (recur))))

(defprotocol Socket
  "The connection control and queued-write interface."
  (try-write [socket buffer])
  (queue-control [socket control callback])
  (queue-write [socket buffer callback])
  (socket-info [socket])
  (socket-lock [socket]))

(defprotocol CompletionSocket
  "Additive outcome-aware write interface."
  (queue-write-completion [socket buffer completion]))

(defprotocol DiagnosticSocket
  "Opt-in ordered write timing markers."
  (queue-diagnostic-start [socket])
  (queue-diagnostic-end [socket marker callback]))

(defrecord WriteDiagnostic [times cancelled?])
(deftype DiagnosticStart [marker])
(deftype DiagnosticEnd [marker callback])

;; One fixed primitive array per sampled segment; only the writer fiber mutates
;; it. Slots are start-marker wait, write count, bytes, write queue wait, first
;; write queue wait, native write time, end-marker wait, and last write end.
(def ^:private diag-start-wait 0)
(def ^:private diag-count 1)
(def ^:private diag-bytes 2)
(def ^:private diag-queue-wait 3)
(def ^:private diag-first-queue-wait 4)
(def ^:private diag-native 5)
(def ^:private diag-end-wait 6)
(def ^:private diag-last-write-end 7)

(defn begin-write-diagnostic!
  "Queue a marker before a sampled response's writes. Returns an opaque token,
  or nil when diagnostics are disabled or another segment is still being queued."
  [socket]
  (queue-diagnostic-start socket))

(defn end-write-diagnostic!
  "Queue an ordered marker after a sampled response's writes. The callback
  receives one result map after the writer reaches the marker or fails."
  [socket marker callback]
  (queue-diagnostic-end socket marker callback))

(defn write
  "Queue a Buffer. The optional callback runs after a successful full write."
  ([socket buffer] (write socket buffer nil))
  ([socket buffer callback]
   (with-lock (socket-lock socket)
     (if (try-write socket buffer)
       (when callback (callback))
       (queue-write socket buffer callback)))))

(defn write-completion
  "Queue a Buffer and return a promise settled with :written or :failed."
  [socket buffer]
  (let [completion (promise)]
    (with-lock (socket-lock socket)
      (if (try-write socket buffer)
        (deliver completion {:status :written})
        (queue-write-completion socket buffer completion)))
    completion))

(defn close
  "Queue close behind accepted writes. Repeated close is idempotent."
  ([socket] (close socket nil))
  ([socket callback]
   (with-lock (socket-lock socket)
     (queue-write socket ::close callback))))

(defn pause-reads
  ([socket] (queue-control socket ::pause-reads nil))
  ([socket callback] (queue-control socket ::pause-reads callback)))

(defn resume-reads
  ([socket] (queue-control socket ::resume-reads nil))
  ([socket callback] (queue-control socket ::resume-reads callback)))

(defn peer-eof-notified?
  "True when the handler's current view includes the terminal EOF notice."
  [socket]
  (if (contains? socket :eof-notified?)
    @(:eof-notified? socket)
    (not (zero? (bit-and (long @(:flags socket)) (long EOF-SEEN))))))

(defn peer-closed?
  "True once the peer's write side has reached EOF."
  [socket]
  (if (contains? socket :eof?)
    @(:eof? socket)
    (not (zero? (bit-and (long @(:flags socket)) (long EOF))))))

(defn- fiber-endpoint [address port]
  (let [host (.getHostAddress address)]
    {:host host :port port :family (if (and host (.contains host ":")) :ipv6 :ipv4)}))

(defn- fiber-socket-info [srv socket]
  {:local-address (:local-endpoint srv)
   :remote-address (fiber-endpoint (.getInetAddress socket) (.getPort socket))
   :fd nil})

(defn- fiber-closed-ex [ctx]
  (let [ex @(:close-ex ctx)]
    (ex-info "Socket closed" {:err ::socket-closed} ex)))

(defn- fiber-on-close! [ctx callback]
  (when callback
    (loop []
      (let [old @(:close-callbacks ctx)]
        (if (:retired? old)
          (submit-callback (:srv ctx) callback)
          (when-not (compare-and-set! (:close-callbacks ctx) old
                                      (update old :callbacks conj callback))
            (recur)))))))

(defn- fiber-retire-callbacks! [ctx]
  (loop []
    (let [old @(:close-callbacks ctx)]
      (when-not (:retired? old)
        (if (compare-and-set! (:close-callbacks ctx) old
                              {:retired? true :callbacks []})
          (doseq [callback (:callbacks old)]
            (submit-callback (:srv ctx) callback))
          (recur))))))

(defn- fiber-queue! [ctx item callback completion]
  (let [close? (identical? item ::close)
        diagnostics? (:diagnostics? ctx)
        data? (instance? teensyp.buffer.Buffer item)
        marker? (and diagnostics?
                     (or (instance? DiagnosticStart item)
                         (instance? DiagnosticEnd item)))
        size (if data? (buf/remaining item) 0)
        timed? (and diagnostics?
                    (or marker? (and data? @(:diagnostic-admitting ctx))))
        enqueued-ns (when timed? (System/nanoTime))
        opts (:opts (:srv ctx))
        limit (:write-buffer-size opts)
        cap (:write-queue-size opts)
        entry (if timed?
                [item (when-not close? callback) completion size enqueued-ns]
                [item (when-not close? callback) completion size])]
    (loop []
      (let [old @(:outbox ctx)
            count (count (:entries old))]
        (if (:closing? old)
          (if close?
            (do (fiber-on-close! ctx callback) nil)
            (throw (fiber-closed-ex ctx)))
          (do
            ;; Only one diagnostic segment can be outstanding per socket, so
            ;; its two control markers may exceed the data-entry cap by at
            ;; most two entries. They carry no write-byte credit.
            (when (and (not close?)
                       (not marker?)
                       (>= (if diagnostics?
                             (- count (:marker-count old 0))
                             count)
                           cap))
              (throw (ex-write-queue-full)))
            (when (and (not close?) (> (+ (:bytes old) size) limit))
              (throw (ex-write-queue-over-capacity)))
            (let [next (-> old
                           (assoc :entries (conj (:entries old) entry)
                                  :bytes (+ (:bytes old) size))
                           (cond-> marker?
                             (update :marker-count (fnil inc 0)))
                           (cond-> close? (assoc :closing? true)))]
              (if (compare-and-set! (:outbox ctx) old next)
                (do
                  (if close?
                    (fiber-on-close! ctx callback)
                    ;; Store the successful write callback in the entry after
                    ;; admission, before waking the writer.
                    nil)
                  (deliver (:signal old) true)
                  nil)
                (recur)))))))))

(defrecord FiberContext [srv socket info lock state outbox paused? pause-signal
                         eof? eof-notified? close-ex close-callbacks done reader-done
                         diagnostic-owner diagnostic-active diagnostic-admitting
                         diagnostics? id]
  Socket
  (try-write [_ _] false)
  (queue-control [ctx event callback]
    (case event
      ::pause-reads (reset! paused? true)
      ::resume-reads (do (reset! paused? false)
                         (deliver @pause-signal true))
      (throw (ex-info "Unknown control event" {:event event})))
    (when callback (submit-callback srv callback))
    nil)
  (queue-write [ctx item callback]
    (fiber-queue! ctx item callback nil))
  (socket-info [_] info)
  (socket-lock [_] lock)
  CompletionSocket
  (queue-write-completion [ctx item completion]
    (fiber-queue! ctx item nil completion))
  DiagnosticSocket
  (queue-diagnostic-start [ctx]
    (when diagnostics?
      (with-lock lock
        (when-not @diagnostic-owner
          (let [marker (->WriteDiagnostic (long-array 8) (volatile! false))]
            (when (compare-and-set! diagnostic-owner nil marker)
              (try
                (fiber-queue! ctx (DiagnosticStart. marker) nil nil)
                (vreset! diagnostic-admitting true)
                marker
                (catch :default e
                  (compare-and-set! diagnostic-owner marker nil)
                  (throw e)))))))))
  (queue-diagnostic-end [ctx marker callback]
    (when-not (and marker (fn? callback))
      (throw (ex-info "Diagnostic marker and callback are required"
                      {:err ::invalid-write-diagnostic})))
    (with-lock lock
      (when-not (identical? marker @diagnostic-owner)
        (throw (ex-info "Diagnostic marker is not active"
                        {:err ::inactive-write-diagnostic})))
      (try
        (fiber-queue! ctx (DiagnosticEnd. marker callback) nil nil)
        (vreset! diagnostic-admitting false)
        (catch :default e
          (vreset! diagnostic-admitting false)
          (vreset! (:cancelled? marker) true)
          (compare-and-set! diagnostic-owner marker nil)
          (throw e))))
    nil))

(defn- fiber-take! [ctx]
  (loop []
    (let [old @(:outbox ctx)]
      (cond
        (seq (:entries old))
        (let [entry (peek (:entries old))
              next (-> old
                       (update :entries pop)
                       (cond-> (and (:diagnostics? ctx)
                                    (or (instance? DiagnosticStart (first entry))
                                        (instance? DiagnosticEnd (first entry))))
                         (update :marker-count dec))
                       (assoc :signal (promise)))]
          (if (compare-and-set! (:outbox ctx) old next)
            entry
            (recur)))

        (:closing? old) [::close nil nil 0]
        :else (do @(:signal old) (recur))))))

(defn- fiber-release-bytes! [ctx n]
  ;; Credit covers both queued and currently writing bytes. A forced stop may
  ;; have cleared the queue first, hence the floor at zero.
  (swap! (:outbox ctx) update :bytes #(max 0 (- % n))))

(defn- diagnostic-result [marker status scheduled-ns]
  (let [^longs times (:times marker)]
    {:status status
     :start-marker-wait-ns (aget times diag-start-wait)
     :write-count (aget times diag-count)
     :bytes (aget times diag-bytes)
     :write-queue-wait-ns (aget times diag-queue-wait)
     :first-write-queue-wait-ns (aget times diag-first-queue-wait)
     :native-write-ns (aget times diag-native)
     :end-marker-wait-ns (aget times diag-end-wait)
     :last-write-to-callback-ns
     (when (pos? (aget times diag-last-write-end))
       (- (System/nanoTime) (aget times diag-last-write-end)))
     :callback-schedule-ns (- (System/nanoTime) scheduled-ns)}))

(defn- submit-diagnostic! [srv marker callback status]
  (let [scheduled-ns (System/nanoTime)]
    (submit-callback srv #(callback (diagnostic-result marker status scheduled-ns)))))

(defn- fiber-fail-pending! [ctx ex]
  (loop []
    (let [old @(:outbox ctx)
          next (assoc old :entries clojure.lang.PersistentQueue/EMPTY
                          :bytes 0 :marker-count 0 :closing? true)]
      (if (compare-and-set! (:outbox ctx) old next)
        (do
          (doseq [[item _ completion _] (:entries old)]
            (when completion
              (deliver completion {:status :failed :exception ex}))
            (when (instance? DiagnosticEnd item)
              (compare-and-set! (:diagnostic-owner ctx)
                                (.-marker ^DiagnosticEnd item) nil)
              (submit-diagnostic! (:srv ctx) (.-marker ^DiagnosticEnd item)
                                  (.-callback ^DiagnosticEnd item) :failed)))
          (deliver (:signal old) true))
        (recur)))))

(defn dispatch-handler!
  "Schedule handler work independently of the connection's read callback.
  It uses the server's handler executor or dedicated fiber pool, so streaming
  handlers can consume request-body chunks while the reader keeps filling the
  bounded body channel. Returns the executor result or fiber handle."
  [socket f]
  (let [srv (:srv socket)]
    (when-not srv
      (throw (ex-info "Socket has no handler dispatcher"
                      {:err ::no-handler-dispatcher})))
    (if-let [pool (:handler-pool srv)]
      (fib/spawn f {:pool pool})
      (execute! (:executor srv) f))))

(defn- fiber-handle! [ctx f]
  (let [srv (:srv ctx)
        pool (:handler-pool srv)]
    ;; Reader fibers already run on this isolated pool in :fiber mode. Handle
    ;; their calls in place, avoiding an executor task and a promise per read.
    ;; The close callback comes from the writer fiber and still crosses into
    ;; the handler pool so blocking user code cannot pin socket carriers.
    (if (and pool
             (when-let [current (fib/current-fiber)]
               (identical? (fib/pool-of current) pool)))
      (f)
      (let [result (promise)
            run #(try (deliver result {:value (f)})
                      (catch :default e (deliver result {:error e})))]
        (try
          (dispatch-handler! ctx run)
          (catch :default e (deliver result {:error e})))
        (let [{:keys [value error]} @result]
          (if error (throw error) value))))))

(defn- fiber-concat [^bytes left ^bytes right n]
  (let [l (alength left)
        out (byte-array (+ l n))]
    (System/arraycopy left 0 out 0 l)
    (System/arraycopy right 0 out l n)
    out))

(defn- fiber-dispatch! [ctx handler ^bytes bytes terminal?]
  ;; A socket read can contain several complete requests. Give the handler
  ;; the unconsumed tail again while it makes progress, without waiting for a
  ;; new network byte that might never arrive.
  (loop [pending bytes first? true]
    (if (and (or (pos? (alength pending)) (and terminal? first?))
             (not (:closing? @(:outbox ctx)))
             (not @(:paused? ctx)))
      (let [view (buf/wrap pending)
            next-state
            (fiber-handle! ctx
              #(do (when terminal? (reset! (:eof-notified? ctx) true))
                   (handler @(:state ctx) ctx view)))
            consumed (buf/position view)
            left (buf/remaining view)
            remaining (if (zero? left) no-bytes (buf/get-bytes! view left))]
        (reset! (:state ctx) next-state)
        (if (and (pos? consumed)
                 (pos? (alength remaining))
                 (not @(:paused? ctx)))
          (recur remaining false)
          remaining))
      pending)))

(defn- fiber-read-loop! [ctx]
  (let [socket (:socket ctx)
        input (.getInputStream socket)
        cap (get-in ctx [:srv :opts :read-buffer-size])
        scratch (byte-array cap)
        handler (get-in ctx [:srv :opts :handler])]
    (try
      (let [initial (fiber-handle! ctx #(handler ctx))]
        (reset! (:state ctx) initial)
        (loop [unread no-bytes]
          (cond
            (:closing? @(:outbox ctx)) nil
            @(:eof? ctx) nil
            @(:paused? ctx)
            (do (deref (deref (:pause-signal ctx)))
                (reset! (:pause-signal ctx) (promise))
                (recur (fiber-dispatch! ctx handler unread false)))
            :else
            (do
              (when (> (alength unread) cap)
                (throw (ex-info "Read buffer full without progress"
                                {:err ::read-buffer-full})))
              (let [n (try
                        (.read input scratch 0 (int (max 1 (- cap (alength unread)))))
                        (catch SocketTimeoutException _ 0))
                    terminal? (neg? n)
                    all (if (or terminal? (zero? n))
                          unread
                          (fiber-concat unread scratch n))]
                (when terminal? (reset! (:eof? ctx) true))
                (let [remaining
                      (if (or terminal? (pos? n))
                        (fiber-dispatch! ctx handler all terminal?)
                        all)]
                  (when-not terminal?
                    (recur remaining))))))))
      (catch :default e
        (when-not (:closing? @(:outbox ctx))
          (compare-and-set! (:close-ex ctx) nil e)
          (report-error (:srv ctx) e)
          (try (fiber-queue! ctx ::close nil nil) (catch :default _ nil))))
      (finally (deliver (:reader-done ctx) true)))))

(defn- fiber-write-loop! [ctx]
  (let [socket (:socket ctx)
        output (.getOutputStream socket)
        srv (:srv ctx)]
    (try
      (loop []
        (let [[item callback completion size enqueued-ns] (fiber-take! ctx)]
          (cond
            (identical? item ::close) nil

            (and (:diagnostics? ctx) (instance? DiagnosticStart item))
            (let [marker (.-marker ^DiagnosticStart item)
                  ^longs times (:times marker)]
              (aset times diag-start-wait (- (System/nanoTime) enqueued-ns))
              (vreset! (:diagnostic-active ctx)
                       (when-not @(:cancelled? marker) marker))
              (recur))

            (and (:diagnostics? ctx) (instance? DiagnosticEnd item))
            (let [marker (.-marker ^DiagnosticEnd item)
                  ^longs times (:times marker)]
              (aset times diag-end-wait (- (System/nanoTime) enqueued-ns))
              (vreset! (:diagnostic-active ctx) nil)
              (compare-and-set! (:diagnostic-owner ctx) marker nil)
              (submit-diagnostic! srv marker (.-callback ^DiagnosticEnd item)
                                  :written)
              (recur))

            :else
            (do
              (try
                (let [n (buf/remaining item)
                      off (buf/position item)
                      ^bytes bytes (:arr item)
                      marker (when (:diagnostics? ctx)
                               (let [m @(:diagnostic-active ctx)]
                                 (when-not (and m @(:cancelled? m)) m)))
                      ^longs times (when marker (:times marker))
                      write-start-ns (when marker (System/nanoTime))]
                  ;; The caller owns this Buffer until settlement. Jolt's
                  ;; OutputStream accepts a byte-array slice, so avoid making
                  ;; a second full-size copy for every queued write.
                  (buf/set-position! item (+ off n))
                  (try
                    (.write output bytes (int off) (int n))
                    (finally
                      (when marker
                        (let [end-ns (System/nanoTime)
                              queue-ns (- write-start-ns enqueued-ns)]
                          (when (zero? (aget times diag-count))
                            (aset times diag-first-queue-wait queue-ns))
                          (aset times diag-count (inc (aget times diag-count)))
                          (aset times diag-bytes (+ n (aget times diag-bytes)))
                          (aset times diag-queue-wait
                                (+ queue-ns (aget times diag-queue-wait)))
                          (aset times diag-native
                                (+ (- end-ns write-start-ns)
                                   (aget times diag-native)))
                          (aset times diag-last-write-end end-ns)))))
                  (when completion
                    (deliver completion {:status :written}))
                  (when callback (submit-callback srv callback))
                  (fiber-release-bytes! ctx size))
                (catch :default e
                  (fiber-release-bytes! ctx size)
                  (when completion
                    (deliver completion {:status :failed :exception e}))
                  (throw e)))
              (recur)))))
      (catch :default e
        (compare-and-set! (:close-ex ctx) nil e)
        (fiber-fail-pending! ctx e)
        (report-error srv e))
      (finally
        (reset! (:paused? ctx) false)
        (deliver @(:pause-signal ctx) true)
        @(:reader-done ctx)
        (when-not @(:close-ex ctx)
          ;; A close with unread request bytes can turn a successfully written
          ;; HTTP error into TCP RST. Send FIN first and discard a bounded
          ;; amount of peer input before retiring the descriptor.
          (try
            (.shutdownOutput socket)
            (.setSoTimeout socket 25)
            (let [input (.getInputStream socket)
                  scratch (byte-array 4096)
                  deadline (+ (System/nanoTime) 100000000)]
              (loop [left 1048576]
                (when (and (pos? left) (< (System/nanoTime) deadline))
                  (let [n (try (.read input scratch 0 (int (min left 4096)))
                               (catch SocketTimeoutException _ 0))]
                    (when (pos? n) (recur (- left n)))))))
            (catch :default _ nil)))
        (try (.close socket) (catch :default _ nil))
        (try
          (fiber-handle! ctx #((get-in srv [:opts :handler]) @(:state ctx) @(:close-ex ctx)))
          (catch :default e (report-error srv e)))
        (fiber-retire-callbacks! ctx)
        (swap! (:conns srv) dissoc (:id ctx))
        (deliver (:done ctx) true)))))

(defn- fiber-new-context [srv socket]
  (let [id (vswap! (:connection-id srv) inc)
        ctx (->FiberContext
              srv socket (fiber-socket-info srv socket) (ReentrantLock.)
              (atom nil)
              (atom {:entries clojure.lang.PersistentQueue/EMPTY
                     :bytes 0 :closing? false :signal (promise)})
              (atom false) (atom (promise)) (atom false) (atom false)
              (atom nil) (atom {:retired? false :callbacks []})
              (promise) (promise) (atom nil) (volatile! nil) (volatile! false)
              (get-in srv [:opts :write-diagnostics?]) id)]
    ;; Only the accept fiber assigns IDs. Registry operations need not hash
    ;; the context and its server options.
    (swap! (:conns srv) assoc id ctx)
    (if-let [pool (:handler-pool srv)]
      (fib/spawn #(fiber-read-loop! ctx) {:pool pool})
      (fib/spawn #(fiber-read-loop! ctx)))
    (fib/spawn #(fiber-write-loop! ctx))
    ctx))

(defn- fiber-accept-loop! [srv]
  (let [listener (:listener srv)]
    (try
      (loop []
        (when @(:running? srv)
          (let [socket (try (.accept listener)
                            (catch SocketTimeoutException _ nil))]
            (when socket
              (if @(:running? srv)
                (if (>= (count @(:conns srv)) (:max-connections srv))
                  (.close socket)
                  (try
                    (.setTcpNoDelay socket true)
                    (.setSoTimeout socket 1000)
                    (fiber-new-context srv socket)
                    (catch :default e
                      (try (.close socket) (catch :default _ nil))
                      (report-error srv e))))
                (.close socket)))
            (recur))))
      (catch :default e
        (when @(:running? srv) (report-error srv e)))
      (finally (deliver (:accept-done srv) true)))))

(defn- fiber-stop! [srv]
  (when (compare-and-set! (:running? srv) true false)
    (try (.close (:listener srv)) (catch :default _ nil))
    (fib/spawn
      (fn []
        (try
          @(:accept-done srv)
          (doseq [ctx (vals @(:conns srv))]
            (try (fiber-queue! ctx ::close nil nil)
                 (catch :default _ nil)))
          (loop []
            (when (seq @(:conns srv))
              (doseq [ctx (vals @(:conns srv))]
                @(:done ctx))
              (recur)))
          (loop []
            (when-let [pending (seq @(:callback-tasks srv))]
              (doseq [done pending] @done)
              (recur)))
          (when (:shutdown-executor? srv)
            (shutdown-and-await! (:executor srv)))
          (when (:shutdown-callback-executor? srv)
            (shutdown-and-await! (:callback-executor srv)))
          (when-let [pool (:handler-pool srv)]
            (fib/shutdown! pool))
          (catch :default e
            (report-error srv e))
          (finally (deliver (:stopped srv) true))))))
  (when (= ::stop-timeout
           (deref (:stopped srv) (:stop-timeout-ms srv) ::stop-timeout))
    (let [e (ex-info "Timed out waiting for server cleanup"
                     {:err ::stop-timeout
                      :timeout-ms (:stop-timeout-ms srv)
                      :port (:port srv)})]
      (doseq [ctx (vals @(:conns srv))]
        (compare-and-set! (:close-ex ctx) nil e)
        (fiber-fail-pending! ctx e)
        (try (.close (:socket ctx)) (catch :default _ nil))
        (deliver @(:pause-signal ctx) true))
      (throw e)))
  nil)

(defn- run-fiber-server [opts]
  (let [{:keys [port handler backlog read-buffer-size write-buffer-size write-queue-size
                reuse-address? recv-buffer-size executor pool-size max-connections
                handler-dispatch
                write-diagnostics?
                callback-executor callback-pool-size shutdown-executor?
                shutdown-callback-executor? stop-timeout-ms error-logger]
         :or {backlog 1024 read-buffer-size 8192 write-buffer-size 32768 write-queue-size 64
              pool-size 4 callback-pool-size 2 max-connections 1024
              handler-dispatch :executor
              stop-timeout-ms 5000 error-logger default-error-logger}} opts]
    (assert (int? port) ":port is required and must be an int")
    (assert (fn? handler) ":handler is required")
    (assert (and (int? backlog) (pos? backlog))
            ":backlog must be a positive int")
    (assert (and (int? read-buffer-size) (pos? read-buffer-size))
            ":read-buffer-size must be positive")
    (assert (and (int? write-buffer-size) (pos? write-buffer-size))
            ":write-buffer-size must be positive")
    (assert (and (int? max-connections) (pos? max-connections))
            ":max-connections must be positive")
    (assert (and (int? pool-size) (pos? pool-size))
            ":pool-size must be positive")
    (when-not (or (nil? write-diagnostics?) (boolean? write-diagnostics?))
      (throw (ex-info ":write-diagnostics? must be boolean"
                      {:err ::invalid-write-diagnostics})))
    (when-not (#{:executor :fiber} handler-dispatch)
      (throw (ex-info "Unknown handler dispatch mode"
                      {:err ::invalid-handler-dispatch
                       :handler-dispatch handler-dispatch})))
    (when (and (= :fiber handler-dispatch) executor)
      (throw (ex-info ":executor cannot be supplied with :handler-dispatch :fiber"
                      {:err ::fiber-dispatch-with-executor})))
    (let [listener (ServerSocket.)
          owns-ex? (and (= :executor handler-dispatch) (nil? executor))
          owns-cb? (nil? callback-executor)
          ex (when (= :executor handler-dispatch)
               (or executor (Executors/newFixedThreadPool (int pool-size))))
          handler-pool (when (= :fiber handler-dispatch)
                         (fib/pool {:name :teensyp-handler :size pool-size}))
          cb-ex (or callback-executor
                    (Executors/newFixedThreadPool (int callback-pool-size)))]
      (try
        (when (and ex (identical? ex cb-ex))
          (throw (ex-info ":executor and :callback-executor must be different pools"
                          {:err ::shared-handler-callback-executor})))
        (.setReuseAddress listener (boolean reuse-address?))
        (when recv-buffer-size (.setReceiveBufferSize listener (int recv-buffer-size)))
        (.bind listener (InetSocketAddress. "127.0.0.1" (int port)) (int backlog))
        (.setSoTimeout listener 250)
        (let [actual-port (.getLocalPort listener)
              srv {:listener listener :port actual-port
                   :local-endpoint (fiber-endpoint (.getInetAddress listener) actual-port)
                   :max-connections max-connections
                   :conns (atom {}) :connection-id (volatile! 0) :running? (atom true)
                   :accept-done (promise) :stopped (promise)
                   :executor ex :handler-pool handler-pool
                   :callback-executor cb-ex
                   :shutdown-executor? (and ex (or owns-ex? shutdown-executor?))
                   :shutdown-callback-executor? (or owns-cb? shutdown-callback-executor?)
                   :callback-tasks (task-tracker)
                   :stop-timeout-ms (long stop-timeout-ms)
                   :opts {:handler handler :read-buffer-size read-buffer-size
                          :write-buffer-size write-buffer-size
                          :write-queue-size write-queue-size
                          :write-diagnostics? (boolean write-diagnostics?)
                          :error-logger error-logger}}
              stop-fn #(fiber-stop! srv)]
          (fib/spawn #(fiber-accept-loop! srv))
          {:teensyp/server true :engine :fiber :srv srv
           :listener listener :port actual-port
           :running? (:running? srv) :stopped (:stopped srv)
           :stop stop-fn :close stop-fn})
        (catch :default e
          (try (.close listener) (catch :default _ nil))
          (when owns-ex? (.shutdown ex))
          (when handler-pool (fib/shutdown! handler-pool))
          (when owns-cb? (.shutdown cb-ex))
          (throw e))))))

(defn run-server
  "Start a fiber-backed TCP server. Accepts a map or keyword options."
  [& opts]
  (let [m (if (and (= 1 (count opts)) (map? (first opts)))
            (first opts) (apply hash-map opts))]
    (run-fiber-server m)))

(defn stop-server
  "Stop accepting, retire active connections, and await bounded cleanup."
  [server]
  ((:stop server))
  nil)
