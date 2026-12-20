//
//  AnisetteProvider.swift
//  SideStore
//
//  Created by Magesh K on 8/9/26.
//  Copyright © 2026 SideStore. All rights reserved.
//

import Foundation
import AnisetteKit
import SideSign

enum AnisetteProvider {
    private struct FetchResult: Sendable {
        let data: ALTAnisetteData
        let newAdiBlob: Data?
    }

    private static let multiServerHeaderFetchTimeout: TimeInterval = 8.0
    private static let singleServerHeaderFetchTimeout: TimeInterval = 16.0
    private static let serverReachabilityProbeTimeout: TimeInterval = 5.0

    static func fetch(handler: AnisetteServerHandler? = nil) async throws -> ALTAnisetteData {
        if UserDefaults.standard.useOnDeviceAnisette {
            debugLog("[AnisetteProvider] Fetching anisette via On-Device Anisette (ODA)...")
            do {
                return try await OnDeviceAnisetteManager.shared.fetchAnisetteData()
            } catch {
                debugLog("[AnisetteProvider] On-Device Anisette failed (\(error.localizedDescription)); falling back to remote servers...")
                return try await fetchRemote(handler: handler, allowRotationOverride: true)
            }
        } else {
            debugLog("[AnisetteProvider] Fetching anisette via remote server...")
            return try await fetchRemote(handler: handler, allowRotationOverride: false)
        }
    }

    static func shouldReprovision(for error: Error) -> Bool {
        if let anisetteError = error as? SideSign.AnisetteError {
            if case .badServerResponse(let statusCode, let payload) = anisetteError {
                let trimmed = payload.trimmingCharacters(in: .whitespacesAndNewlines)
                // RemoteAnisetteDataProvider wraps v3 /v3/get_headers "GetHeadersError" JSON
                // as badServerResponse(statusCode: -1, payload: message).
                if statusCode == -1 && !trimmed.isEmpty {
                    return true
                }
                if (statusCode == 400 || statusCode == 422) && matchesReprovisionIndicators(trimmed) {
                    return true
                }
            }
        }

        let combined = "\(error.localizedDescription) \(String(describing: error))"
        return matchesReprovisionIndicators(combined)
    }

    private static func matchesReprovisionIndicators(_ text: String) -> Bool {
        let lower = text.lowercased()
        let indicators = [
            "-45061",
            "-45063",
            "not provisioned",
            "reprovision",
            "adi_pb",
            "adi.pb",
            "modern-profile",
            "adiexception",
            "adiotprequest",
            "invalid argument or binary format"
        ]
        return indicators.contains(where: { lower.contains($0) })
    }

    private static func fetchRemote(
        handler: AnisetteServerHandler? = nil,
        allowRotationOverride: Bool = false
    ) async throws -> ALTAnisetteData {
        var serverUrlStrings = await AnisetteServersManager.shared.getActiveServerURLs()
        if serverUrlStrings.isEmpty {
            debugLog("[AnisetteProvider] Local Anisette server list is empty; syncing from remote catalog...")
            _ = try? await AnisetteServersManager.shared.syncWithRemote()
            serverUrlStrings = await AnisetteServersManager.shared.getActiveServerURLs()
        }

        var activeServers = serverUrlStrings.compactMap { URL(string: $0) }
        let preferredServerString = UserDefaults.standard.menuAnisetteURL
        if activeServers.isEmpty {
            for raw in [preferredServerString, AppConstants.Anisette.Servers.defaultServerURL] where !raw.isEmpty {
                if let url = URL(string: raw), !activeServers.contains(url) {
                    activeServers.append(url)
                }
            }
        }
        guard !activeServers.isEmpty else {
            throw AnisetteError.noServersConfigured
        }

        let rotationEnabled = allowRotationOverride || !UserDefaults.standard.disableAnisetteRotation
        let candidates = orderedCandidateServers(
            from: activeServers,
            preferredURLString: preferredServerString,
            rotationEnabled: rotationEnabled
        )
        guard !candidates.isEmpty else {
            throw AnisetteError.noServersConfigured
        }

        let identifier = await AnisetteConfigManager.shared.resolveDeviceIdentifier()
        let headers = await AnisetteConfigManager.shared.makeRequestHeaders()
        let onError = makeOutdatedServerHandler(handler: handler)

        var triedServerKeys = Set<String>()
        var lastError: Error?

        if let data = try await attemptServers(
            candidates,
            identifier: identifier,
            headers: headers,
            onError: onError,
            triedServerKeys: &triedServerKeys,
            lastError: &lastError
        ) {
            return data
        }

        // If rotation is enabled and all cached servers failed, refresh the catalog once (rate-limited)
        // and try any newly discovered servers.
        if rotationEnabled {
            await AnisetteServersManager.shared.syncOnFailureIfNeeded()
            let refreshedServers = await AnisetteServersManager.shared
                .getActiveServerURLs()
                .compactMap { URL(string: $0) }
                .filter { !triedServerKeys.contains(AnisetteConfigManager.serverBlobKey(for: $0)) }

            if !refreshedServers.isEmpty {
                debugLog("[AnisetteProvider] Trying \(refreshedServers.count) newly synced Anisette server(s)...")
                if let data = try await attemptServers(
                    refreshedServers,
                    identifier: identifier,
                    headers: headers,
                    onError: onError,
                    triedServerKeys: &triedServerKeys,
                    lastError: &lastError
                ) {
                    return data
                }
            }
        }

        throw lastError ?? AnisetteError.allServersFailed
    }

    private static func attemptServers(
        _ servers: [URL],
        identifier: UUID,
        headers: AnisetteRequestHeaders,
        onError: @escaping @Sendable (Error) async throws -> Bool,
        triedServerKeys: inout Set<String>,
        lastError: inout Error?
    ) async throws -> ALTAnisetteData? {
        let hasMultiple = servers.count > 1
        var deferredUnreachable: [URL] = []

        for (index, serverURL) in servers.enumerated() {
            let serverKey = AnisetteConfigManager.serverBlobKey(for: serverURL)
            guard triedServerKeys.insert(serverKey).inserted else {
                continue
            }

            let existingBlob = await AnisetteConfigManager.shared.adiBlob(forServerKey: serverKey)
            if existingBlob == nil && hasMultiple {
                let reachable = await probeServerReachable(serverURL)
                if !reachable {
                    debugLog("[AnisetteProvider] Skipping unreachable server [\(index + 1)/\(servers.count)]: \(serverURL.absoluteString)")
                    deferredUnreachable.append(serverURL)
                    continue
                }
            }

            debugLog("[AnisetteProvider] Attempting server [\(index + 1)/\(servers.count)]: \(serverURL.absoluteString) (hasCachedBlob: \(existingBlob != nil))...")
            do {
                let data = try await fetchFromServer(
                    serverURL,
                    serverKey: serverKey,
                    existingBlob: existingBlob,
                    identifier: identifier,
                    headers: headers,
                    hasMultipleCandidates: hasMultiple,
                    onError: onError
                )
                UserDefaults.standard.menuAnisetteURL = serverURL.absoluteString
                debugLog("[AnisetteProvider] Successfully fetched Anisette data from \(serverURL.absoluteString)")
                return data
            } catch {
                lastError = error
                debugLog("[AnisetteProvider] Server [\(index + 1)/\(servers.count)] '\(serverURL.absoluteString)' failed: \(error.localizedDescription)")
            }
        }

        // If every server failed the quick reachability probe (e.g. high-latency cellular),
        // give the first deferred server one direct attempt before failing out.
        if lastError == nil, let fallbackServer = deferredUnreachable.first {
            let serverKey = AnisetteConfigManager.serverBlobKey(for: fallbackServer)
            debugLog("[AnisetteProvider] All servers failed quick probe; trying primary candidate '\(fallbackServer.absoluteString)' directly...")
            do {
                let data = try await fetchFromServer(
                    fallbackServer,
                    serverKey: serverKey,
                    existingBlob: nil,
                    identifier: identifier,
                    headers: headers,
                    hasMultipleCandidates: false,
                    onError: onError
                )
                UserDefaults.standard.menuAnisetteURL = fallbackServer.absoluteString
                debugLog("[AnisetteProvider] Successfully fetched Anisette data from \(fallbackServer.absoluteString)")
                return data
            } catch {
                lastError = error
                debugLog("[AnisetteProvider] Direct fallback to '\(fallbackServer.absoluteString)' failed: \(error.localizedDescription)")
            }
        }

        return nil
    }

    private static func fetchFromServer(
        _ serverURL: URL,
        serverKey: String,
        existingBlob: Data?,
        identifier: UUID,
        headers: AnisetteRequestHeaders,
        hasMultipleCandidates: Bool,
        onError: @escaping @Sendable (Error) async throws -> Bool
    ) async throws -> ALTAnisetteData {
        let provider = SideSign.AnisetteDataManager.shared

        if let existingBlob = existingBlob, !existingBlob.isEmpty {
            let timeout = hasMultipleCandidates ? multiServerHeaderFetchTimeout : singleServerHeaderFetchTimeout
            do {
                let result = try await withTimeout(seconds: timeout) {
                    let (data, newBlob) = try await provider.fetchAnisetteData(
                        mode: .remote(server: serverURL),
                        identifier: identifier,
                        existingAdiBlob: existingBlob,
                        headers: headers,
                        onError: onError
                    )
                    return FetchResult(data: data, newAdiBlob: newBlob)
                }

                if let freshBlob = result.newAdiBlob, !freshBlob.isEmpty {
                    await AnisetteConfigManager.shared.saveAdiBlob(freshBlob, forServerKey: serverKey)
                } else {
                    await AnisetteConfigManager.shared.recordSuccessfulBlobReuse(existingBlob, forServerKey: serverKey)
                }
                return result.data
            } catch {
                guard shouldReprovision(for: error) else {
                    throw error
                }

                debugLog("[AnisetteProvider] Server '\(serverURL.absoluteString)' rejected stored adi.pb (\(error.localizedDescription)); clearing stale adi.pb and reprovisioning once...")
                provider.clearCache()
                await AnisetteConfigManager.shared.clearAdiBlob(forServerKey: serverKey)
            }
        }

        // Fresh provisioning path (either no stored blob for this server, or stored blob was rejected).
        let (anisetteData, newAdiBlob) = try await provider.fetchAnisetteData(
            mode: .remote(server: serverURL),
            identifier: identifier,
            existingAdiBlob: nil,
            headers: headers,
            onError: onError
        )

        if let freshBlob = newAdiBlob, !freshBlob.isEmpty {
            await AnisetteConfigManager.shared.saveAdiBlob(freshBlob, forServerKey: serverKey)
            debugLog("[AnisetteProvider] Provisioned and cached fresh adi.pb (\(freshBlob.count) bytes) for \(serverKey)")
        }

        return anisetteData
    }

    private static func orderedCandidateServers(
        from activeServers: [URL],
        preferredURLString: String,
        rotationEnabled: Bool
    ) -> [URL] {
        var deduped: [URL] = []
        var seen = Set<String>()
        for url in activeServers {
            let key = AnisetteConfigManager.serverBlobKey(for: url)
            if seen.insert(key).inserted {
                deduped.append(url)
            }
        }

        let preferredURL = preferredURLString.isEmpty ? nil : URL(string: preferredURLString)
        let preferredKey = preferredURL.map { AnisetteConfigManager.serverBlobKey(for: $0) }

        if let preferredKey = preferredKey,
           let startIndex = deduped.firstIndex(where: { AnisetteConfigManager.serverBlobKey(for: $0) == preferredKey }) {
            if !rotationEnabled {
                return [deduped[startIndex]]
            }
            return Array(deduped[startIndex...]) + Array(deduped[..<startIndex])
        }

        if let preferredURL = preferredURL {
            if !rotationEnabled {
                return [preferredURL]
            }
            return [preferredURL] + deduped
        }

        if !rotationEnabled, let first = deduped.first {
            return [first]
        }
        return deduped
    }

    private enum ProbeResult {
        case ok
        case notFound
        case unreachable
    }

    private static func probeServerReachable(_ serverURL: URL) async -> Bool {
        let v3URL = serverURL.appendingPathComponent("v3").appendingPathComponent("client_info")
        switch await probeEndpoint(v3URL) {
        case .ok:
            return true
        case .notFound:
            return await probeEndpoint(serverURL) == .ok
        case .unreachable:
            return false
        }
    }

    private static func probeEndpoint(_ url: URL) async -> ProbeResult {
        var req = URLRequest(url: url)
        req.httpMethod = "GET"
        req.timeoutInterval = serverReachabilityProbeTimeout
        req.cachePolicy = .reloadIgnoringLocalCacheData

        do {
            let (_, response) = try await URLSession.shared.data(for: req)
            if let http = response as? HTTPURLResponse {
                if (200...299).contains(http.statusCode) {
                    return .ok
                }
                if http.statusCode == 404 || http.statusCode == 405 {
                    return .notFound
                }
            }
            return .unreachable
        } catch {
            return .unreachable
        }
    }

    private static func withTimeout<T: Sendable>(
        seconds: TimeInterval,
        operation: @escaping @Sendable () async throws -> T
    ) async throws -> T {
        try await withThrowingTaskGroup(of: T.self) { group in
            group.addTask {
                try await operation()
            }
            group.addTask {
                let nanos = UInt64(max(0.1, seconds) * 1_000_000_000)
                try await Task.sleep(nanoseconds: nanos)
                throw URLError(.timedOut, userInfo: [
                    NSLocalizedDescriptionKey: "Anisette server request timed out after \(Int(seconds))s."
                ])
            }
            guard let result = try await group.next() else {
                throw URLError(.timedOut)
            }
            group.cancelAll()
            return result
        }
    }

    private static func makeOutdatedServerHandler(
        handler: AnisetteServerHandler?
    ) -> @Sendable (Error) async throws -> Bool {
        return { error in
            if let anisetteError = error as? SideSign.AnisetteError,
               case .outdatedV1Server(let serverURL, _) = anisetteError {
                if UserDefaults.standard.defaultServerURL == serverURL.absoluteString {
                    return true
                }
                if let handler = handler {
                    let shouldContinue = try await handler.warnOutdatedAnisetteServer()
                    if shouldContinue {
                        UserDefaults.standard.defaultServerURL = serverURL.absoluteString
                    }
                    return shouldContinue
                }
            }
            return false
        }
    }
}
