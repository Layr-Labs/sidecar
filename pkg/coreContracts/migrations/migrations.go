package migrations

import (
	_02503191547_initializeAllNewContracts "github.com/Layr-Labs/sidecar/pkg/coreContracts/migrations/202503191547_initializeAllNewContracts"
	_202506181424_updateSepoliaAddresses "github.com/Layr-Labs/sidecar/pkg/coreContracts/migrations/202506181424_updateSepoliaAddresses"
	_202507030921_holeskyRedistribution "github.com/Layr-Labs/sidecar/pkg/coreContracts/migrations/202507030921_holeskyRedistribution"
	_202507281314_taskMailboxContracts "github.com/Layr-Labs/sidecar/pkg/coreContracts/migrations/202507281314_taskMailboxContracts"
	_202507291037_crossChainRegistryContracts "github.com/Layr-Labs/sidecar/pkg/coreContracts/migrations/202507291037_crossChainRegistryContracts"
	_202507311116_verificationAndTableContracts "github.com/Layr-Labs/sidecar/pkg/coreContracts/migrations/202507311116_verificationAndTableContracts"
	_202509162116_upgradeAllocationManagerImpl "github.com/Layr-Labs/sidecar/pkg/coreContracts/migrations/202509162116_upgradeAllocationManagerImpl"
	_202509241754_newMainnetAddresses "github.com/Layr-Labs/sidecar/pkg/coreContracts/migrations/202509241754_newMainnetAddresses"
	_202509251838_updateStrategyAndDelegationImpl "github.com/Layr-Labs/sidecar/pkg/coreContracts/migrations/202509251838_updateStrategyAndDelegationImpl"
	_202511101200_preprodHoodiDeployment "github.com/Layr-Labs/sidecar/pkg/coreContracts/migrations/202511101200_preprodHoodiDeployment"
	_202511170958_preprodHoodiMultichain "github.com/Layr-Labs/sidecar/pkg/coreContracts/migrations/202511170958_preprodHoodiMultichain"
	_202511211117_upgradePreprodHoodi "github.com/Layr-Labs/sidecar/pkg/coreContracts/migrations/202511211117_upgradePreprodHoodi"
	_202601301056_mainnetSlashingUxImprovements "github.com/Layr-Labs/sidecar/pkg/coreContracts/migrations/202601301056_mainnetSlashingUxImprovements"
	_202602050924_upgradeTestnetHoodi "github.com/Layr-Labs/sidecar/pkg/coreContracts/migrations/202602050924_upgradeTestnetHoodi"
	_202602060110_upgradeTestnetSepolia "github.com/Layr-Labs/sidecar/pkg/coreContracts/migrations/202602060110_upgradeTestnetSepolia"
	_202602061552_rewardsCoordinatorAndStrategyManager "github.com/Layr-Labs/sidecar/pkg/coreContracts/migrations/202602061552_rewardsCoordinatorAndStrategyManager"
	_202603031000_mainnetRewardsCoordinatorAndStrategyManager "github.com/Layr-Labs/sidecar/pkg/coreContracts/migrations/202603031000_mainnetRewardsCoordinatorAndStrategyManager"
	_202606021954_upgradePreprodHoodiImplContracts "github.com/Layr-Labs/sidecar/pkg/coreContracts/migrations/202606021954_upgradePreprodHoodiImplContracts"
	_202610291200_mainnetUpgradeAllImplContracts "github.com/Layr-Labs/sidecar/pkg/coreContracts/migrations/202610291200_mainnetUpgradeAllImplContracts"
	_202612291200_mainnetDisableBurnImplContracts "github.com/Layr-Labs/sidecar/pkg/coreContracts/migrations/202612291200_mainnetDisableBurnImplContracts"
	"github.com/Layr-Labs/sidecar/pkg/coreContracts/types"
)

func GetCoreContractMigrations() []types.ICoreContractMigration {
	return []types.ICoreContractMigration{
		&_02503191547_initializeAllNewContracts.ContractMigration{},
		&_202506181424_updateSepoliaAddresses.ContractMigration{},
		&_202507030921_holeskyRedistribution.ContractMigration{},
		&_202507291037_crossChainRegistryContracts.ContractMigration{},
		&_202507281314_taskMailboxContracts.ContractMigration{},
		&_202507311116_verificationAndTableContracts.ContractMigration{},
		&_202509162116_upgradeAllocationManagerImpl.ContractMigration{},
		&_202509241754_newMainnetAddresses.ContractMigration{},
		&_202509251838_updateStrategyAndDelegationImpl.ContractMigration{},
		&_202511101200_preprodHoodiDeployment.ContractMigration{},
		&_202511170958_preprodHoodiMultichain.ContractMigration{},
		&_202511211117_upgradePreprodHoodi.ContractMigration{},
		&_202601301056_mainnetSlashingUxImprovements.ContractMigration{},
		&_202602050924_upgradeTestnetHoodi.ContractMigration{},
		&_202602060110_upgradeTestnetSepolia.ContractMigration{},
		&_202602061552_rewardsCoordinatorAndStrategyManager.ContractMigration{},
		&_202603031000_mainnetRewardsCoordinatorAndStrategyManager.ContractMigration{},
		&_202606021954_upgradePreprodHoodiImplContracts.ContractMigration{},
		&_202610291200_mainnetUpgradeAllImplContracts.ContractMigration{},
		&_202612291200_mainnetDisableBurnImplContracts.ContractMigration{},
	}
}
