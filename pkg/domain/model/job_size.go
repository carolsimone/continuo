package model

import (
	"maps"
	"strconv"
)

// JobAmounts is an amount of memory, in bytes, and of CPU, in thousandths of a
// core. A field of 0 is not set.
type JobAmounts struct {
	MemoryBytes   int64
	CPUMillicores int64
}

// BelowZero reports whether a holds an amount below 0, which no reader takes.
func (a JobAmounts) BelowZero() bool { return a.MemoryBytes < 0 || a.CPUMillicores < 0 }

// MaxJobSizes is the maximum Job size: the most memory and CPU a team may ask
// for one of its nodes. An admin sets Default for every project and Projects
// for one project, by its name.
type MaxJobSizes struct {
	Default  JobAmounts
	Projects map[string]JobAmounts
}

// Of is the maximum of the project: each field is the project's own, else the
// default's. A field both leave out has no maximum.
func (m MaxJobSizes) Of(project string) JobAmounts {
	out := m.Projects[project]
	if out.MemoryBytes == 0 {
		out.MemoryBytes = m.Default.MemoryBytes
	}
	if out.CPUMillicores == 0 {
		out.CPUMillicores = m.Default.CPUMillicores
	}
	return out
}

// Equal reports whether m and o set the same amounts for the same projects.
func (m MaxJobSizes) Equal(o MaxJobSizes) bool {
	return m.Default == o.Default && maps.Equal(m.Projects, o.Projects)
}

// Exceeded says, for a person, how asked, what a node of the project asks for,
// is over the project's maximum: "asks for 32Gi of memory, the maximum for
// project ml is 8Gi". It is empty when asked is within it.
func (m MaxJobSizes) Exceeded(project string, asked JobAmounts) string {
	most := m.Of(project)
	var wants, allows string
	if most.MemoryBytes > 0 && asked.MemoryBytes > most.MemoryBytes {
		wants, allows = MemoryText(asked.MemoryBytes)+" of memory", MemoryText(most.MemoryBytes)
	}
	if most.CPUMillicores > 0 && asked.CPUMillicores > most.CPUMillicores {
		if wants != "" {
			wants, allows = wants+" and ", allows+" and "
		}
		wants, allows = wants+CPUText(asked.CPUMillicores)+" of CPU", allows+CPUText(most.CPUMillicores)
	}
	if wants == "" {
		return ""
	}
	if project != "" {
		project = " for project " + project
	}
	return "asks for " + wants + ", the maximum" + project + " is " + allows
}

// CPUText is thousandths of a core as Kubernetes writes them: whole cores, else
// thousandths ("1", "250m").
func CPUText(milli int64) string {
	if milli%1000 == 0 {
		return strconv.FormatInt(milli/1000, 10)
	}
	return strconv.FormatInt(milli, 10) + "m"
}

// MemoryText is bytes in the largest unit of 1024 that holds them whole ("2Gi",
// "400Mi"), or in bytes.
func MemoryText(bytes int64) string {
	units := []string{"", "Ki", "Mi", "Gi", "Ti"}
	i := 0
	for ; i < len(units)-1 && bytes != 0 && bytes%1024 == 0; i++ {
		bytes /= 1024
	}
	return strconv.FormatInt(bytes, 10) + units[i]
}
