//
//  OnDeviceAnisetteManager.swift
//  SideStore
//
//  Created by Magesh K on 18/08/26.
//  Copyright © 2026 SideStore. All rights reserved.
//

import Foundation
import AnisetteKit
import SideSign

public actor OnDeviceAnisetteManager {
    public static let shared = OnDeviceAnisetteManager()

    private let provider: AnisetteDataManager

    private init() {
        let baseDir: URL?
        if let sharedDir = FileManager.default.altstoreSharedDirectory {
            baseDir = sharedDir.appendingPathComponent(AppConstants.Anisette.hiddenBaseDirectoryName, isDirectory: true)
        } else {
            baseDir = FileManager.default.applicationSupportDirectory
                .appendingPathComponent(AppConstants.Anisette.appSupportSubdirectory, isDirectory: true)
                .appendingPathComponent(AppConstants.Anisette.hiddenBaseDirectoryName, isDirectory: true)
        }
        self.provider = AnisetteDataManager(baseDirectory: baseDir)
    }

    public nonisolated var baseAnisetteDirectory: URL? {
        provider.baseAnisetteDirectory
    }

    public nonisolated var librariesDirectory: URL? {
        provider.libsDir
    }

    public nonisolated var provisioningDirectory: URL? {
        provider.provisioningDir
    }

    public func isReady() async -> Bool {
        provider.isReady()
    }

    public func fetchAnisetteData() async throws -> ALTAnisetteData {
        debugLog("[OnDeviceAnisetteManager] [Fetch] Fetching on-device Anisette headers...")

        let identifierUUID = await AnisetteConfigManager.shared.resolveDeviceIdentifier()
        let blobKey = AnisetteConfigManager.onDeviceBlobKey
        let existingAdiPbData = await AnisetteConfigManager.shared.adiBlob(forServerKey: blobKey)

        if let decoded = existingAdiPbData {
            debugLog("[OnDeviceAnisetteManager] [Fetch] Reusing existing ODA adi.pb from Keychain (\(decoded.count) bytes)")
        } else {
            debugLog("[OnDeviceAnisetteManager] [Fetch] No existing ODA adi.pb in Keychain -> local in-memory provisioning will be performed")
        }

        let headers = await AnisetteConfigManager.shared.makeRequestHeaders()

        let sourceURLString = UserDefaults.standard.menuAnisetteList.isEmpty ? AnisetteServersManager.defaultSource : UserDefaults.standard.menuAnisetteList
        let sourceURL = URL(string: sourceURLString) ?? AppConstants.Anisette.defaultODAMetadataURL
        let fallbackURL = AppConstants.Anisette.defaultODAMetadataURL

        let mode = AnisetteMode.remoteODA(sourceURL: sourceURL, fallbackURL: fallbackURL)

        let anisetteData: ALTAnisetteData
        let newAdiPb: Data?
        do {
            (anisetteData, newAdiPb) = try await provider.fetchAnisetteData(
                mode: mode,
                identifier: identifierUUID,
                existingAdiBlob: existingAdiPbData,
                headers: headers
            )
        } catch {
            guard existingAdiPbData != nil, AnisetteProvider.shouldReprovision(for: error) else {
                throw error
            }
            debugLog("[OnDeviceAnisetteManager] [Fetch] Stored ODA adi.pb rejected (\(error.localizedDescription)); clearing and reprovisioning once...")
            provider.clearCache()
            await AnisetteConfigManager.shared.clearAdiBlob(forServerKey: blobKey)
            (anisetteData, newAdiPb) = try await provider.fetchAnisetteData(
                mode: mode,
                identifier: identifierUUID,
                existingAdiBlob: nil,
                headers: headers
            )
        }

        if let freshBlob = newAdiPb, !freshBlob.isEmpty {
            await AnisetteConfigManager.shared.saveAdiBlob(freshBlob, forServerKey: blobKey)
            debugLog("[OnDeviceAnisetteManager] [Fetch] Fresh local provisioning completed -> saved new ODA adi.pb (\(freshBlob.count) bytes) to Keychain")
        } else if let existingAdiPbData = existingAdiPbData {
            await AnisetteConfigManager.shared.recordSuccessfulBlobReuse(existingAdiPbData, forServerKey: blobKey)
        }

        debugLog("[OnDeviceAnisetteManager] [Fetch] SUCCESS: AnisetteData generated successfully.")
        return anisetteData
    }
}
